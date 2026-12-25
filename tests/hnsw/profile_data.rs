//! Data for the stream measurements: random unit rows or rows read from a
//! headerless little-endian `f32` file, placed on shards evenly or by
//! nearest seed row, with shard images cached on disk.
//!
//! - `PROFILE_VECTORS`: path of the `f32` file (unset: random unit rows).
//! - `PROFILE_OFFSET`: first row read for the corpus (default 0).
//! - `PROFILE_QUERY_OFFSET`: first row read for queries (default: just
//!   past the corpus), so queries are held out.
//! - `PROFILE_PLACEMENT`: `even` (default: row `i` to shard `i % shards`,
//!   so neighbouring rows of one document spread out) or `clustered`: each row goes
//!   to the shard whose seed row it scores highest against, so a query's
//!   best rows crowd onto few shards.
//! - `PROFILE_CACHE`: directory for shard images, reused when present.

use super::*;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

pub(crate) fn read_rows(path: &str, first: usize, n: usize, dim: usize) -> Vec<f32> {
    let mut file = File::open(path).unwrap();
    file.seek(SeekFrom::Start((first * dim * 4) as u64))
        .unwrap();
    let mut bytes = vec![0u8; n * dim * 4];
    file.read_exact(&mut bytes).unwrap();
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| f32::from_le_bytes(*b))
        .collect()
}

/// The corpus as shards: the rows in shard order and where each shard
/// starts, plus the queries. `seed` picks the random rows when no file is
/// named.
pub(crate) struct ProfileData {
    pub(crate) dim: usize,
    pub(crate) corpus: Vec<f32>,
    /// Row index where each shard starts; one more entry than shards.
    pub(crate) starts: Vec<usize>,
    pub(crate) queries: Vec<f32>,
    pub(crate) label: String,
}

impl ProfileData {
    pub(crate) fn load(shards: usize, rows: usize, queries_n: usize, seed: u64) -> Self {
        let dim = env_usize("PROFILE_DIM", 32);
        let total = shards * rows;
        let (corpus, queries, source) = match std::env::var("PROFILE_VECTORS") {
            Ok(path) => {
                let first = env_usize("PROFILE_OFFSET", 0);
                let q_first = env_usize("PROFILE_QUERY_OFFSET", first + total);
                (
                    read_rows(&path, first, total, dim),
                    {
                        // PROFILE_QUERY_STRIDE spreads the queries over the
                        // file, one row every stride rows.
                        let stride = env_usize("PROFILE_QUERY_STRIDE", 1);
                        if stride <= 1 {
                            read_rows(&path, q_first, queries_n, dim)
                        } else {
                            (0..queries_n)
                                .flat_map(|i| read_rows(&path, q_first + i * stride, 1, dim))
                                .collect()
                        }
                    },
                    format!("{path} rows {first}.."),
                )
            }
            Err(_) => (
                unit_vectors(total, dim, seed),
                unit_vectors(queries_n, dim, seed + 1),
                "random unit rows".into(),
            ),
        };
        let placement = std::env::var("PROFILE_PLACEMENT").unwrap_or_else(|_| "even".into());
        let (corpus, starts) = match placement.as_str() {
            "clustered" => clustered(&corpus, dim, shards),
            "balanced" => {
                let groups = placement_rows(&corpus, dim, shards, "balanced");
                let mut out = Vec::with_capacity(corpus.len());
                let mut starts = vec![0];
                for group in groups {
                    for i in group {
                        out.extend_from_slice(&corpus[i * dim..(i + 1) * dim]);
                    }
                    starts.push(out.len() / dim);
                }
                (out, starts)
            }
            _ => round_robin(&corpus, dim, shards),
        };
        let label = format!("{source}, {placement} placement, {dim} dims");
        Self {
            dim,
            corpus,
            starts,
            queries,
            label,
        }
    }

    pub(crate) fn shard_rows(&self, shard: usize) -> &[f32] {
        &self.corpus[self.starts[shard] * self.dim..self.starts[shard + 1] * self.dim]
    }

    /// The shard's image, from the cache when it holds one.
    pub(crate) fn shard_index(&self, shard: usize) -> VectorIndex {
        self.shard_index_timed(shard).0
    }

    /// The bytes of the shard's cached image, 0 when there is none.
    pub(crate) fn shard_image_bytes(&self, shard: usize) -> u64 {
        self.cache_path(shard)
            .and_then(|p| std::fs::metadata(p).ok())
            .map_or(0, |m| m.len())
    }

    pub(crate) fn cache_path(&self, shard: usize) -> Option<PathBuf> {
        let rows = self.shard_rows(shard);
        std::env::var("PROFILE_CACHE").ok().map(|dir| {
            let (m, efc) = graph_params();
            let key = if (m, efc) == (16, 200) {
                format!(
                    "{:016x}-{}-{shard}.hnsw",
                    fingerprint(rows),
                    rows.len() / self.dim
                )
            } else {
                format!(
                    "{:016x}-{}-{shard}-m{m}-efc{efc}.hnsw",
                    fingerprint(rows),
                    rows.len() / self.dim
                )
            };
            PathBuf::from(dir).join(key)
        })
    }

    /// The shard's image and whether it was built (not loaded).
    pub(crate) fn shard_index_timed(&self, shard: usize) -> (VectorIndex, bool) {
        let rows = self.shard_rows(shard);
        let cached = self.cache_path(shard);
        if let Some(path) = cached.as_ref().filter(|p| p.exists()) {
            return (VectorIndex::load(HNSW, path).unwrap(), false);
        }
        let (m, ef_construction) = graph_params();
        let config = pipestream_search::hnsw::HnswConfig {
            m,
            ef_construction,
            ..Default::default()
        };
        let mut index = pipestream_search::hnsw::HnswIndex::new(self.dim, config)
            .unwrap()
            .into_index();
        index.add(rows, self.dim).unwrap();
        index.prepare().unwrap();
        if let Some(path) = cached {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            // Write to a temporary name, then rename into place.
            let tmp = path.with_extension(format!("tmp{}", std::process::id()));
            index.write(&tmp).unwrap();
            std::fs::rename(&tmp, &path).unwrap();
        }
        (index, true)
    }

    /// The exact top `k` row ids (positions in shard order) for `query`.
    pub(crate) fn exact_top(&self, query: &[f32], k: usize) -> Vec<(u64, f32)> {
        use rayon::prelude::*;
        let mut scored: Vec<(u64, f32)> = self
            .corpus
            .par_chunks_exact(self.dim)
            .enumerate()
            .map(|(i, row)| (i as u64, pipestream_search::exact_vectors::dot(row, query)))
            .collect();
        scored.par_sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        scored.truncate(k);
        scored
    }

    /// The exact top `k` of the rows `keep` allows, as [`Self::exact_top`].
    pub(crate) fn exact_top_where(
        &self,
        query: &[f32],
        k: usize,
        keep: &(dyn Fn(usize) -> bool + Sync),
    ) -> Vec<(u64, f32)> {
        use rayon::prelude::*;
        let mut scored: Vec<(u64, f32)> = self
            .corpus
            .par_chunks_exact(self.dim)
            .enumerate()
            .filter(|(i, _)| keep(*i))
            .map(|(i, row)| (i as u64, pipestream_search::exact_vectors::dot(row, query)))
            .collect();
        scored.par_sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        scored.truncate(k);
        scored
    }
}

/// The graph's links: `PROFILE_HNSW_M` (default 16) and
/// `PROFILE_HNSW_EFC` (construction beam, default 200).
fn graph_params() -> (u32, u32) {
    (
        env_usize("PROFILE_HNSW_M", 16) as u32,
        env_usize("PROFILE_HNSW_EFC", 200) as u32,
    )
}

/// A cheap fingerprint of a shard's rows, for the cache key.
fn fingerprint(rows: &[f32]) -> u64 {
    let step = (rows.len() / 4096).max(1);
    rows.iter()
        .step_by(step)
        .fold(0xcbf2_9ce4_8422_2325u64, |h, v| {
            (h ^ u64::from(v.to_bits())).wrapping_mul(0x0100_0000_01b3)
        })
}

/// Rows regrouped so each shard holds the rows nearest its seed row (the
/// first row of each `len / shards` stretch).
/// The corpus rows each shard holds, in shard order, for `placement`
/// (`clustered`, else round robin).
pub(crate) fn placement_rows(
    corpus: &[f32],
    dim: usize,
    shards: usize,
    placement: &str,
) -> Vec<Vec<usize>> {
    let n = corpus.len() / dim;
    if placement != "clustered" && placement != "balanced" {
        return (0..shards)
            .map(|s| (s..n).step_by(shards).collect())
            .collect();
    }
    let seeds: Vec<&[f32]> = (0..shards)
        .map(|s| &corpus[(s * n / shards) * dim..(s * n / shards + 1) * dim])
        .collect();
    if placement == "balanced" {
        return balanced(corpus, dim, &seeds, n.div_ceil(shards));
    }
    let mut groups: Vec<Vec<usize>> = vec![Vec::new(); shards];
    for (i, row) in corpus.chunks_exact(dim).enumerate() {
        let best = (0..shards)
            .max_by(|&a, &b| {
                let sa = pipestream_search::exact_vectors::dot(row, seeds[a]);
                let sb = pipestream_search::exact_vectors::dot(row, seeds[b]);
                sa.total_cmp(&sb)
            })
            .unwrap();
        groups[best].push(i);
    }
    groups
}

/// Grouped by topic with equal sizes: rows are taken most confident first
/// (highest similarity to their nearest seed), and each goes to the most
/// similar seed's shard that still has room under `cap`. Within a shard
/// rows keep corpus order.
fn balanced(corpus: &[f32], dim: usize, seeds: &[&[f32]], cap: usize) -> Vec<Vec<usize>> {
    use rayon::prelude::*;
    let shards = seeds.len();
    let sims: Vec<Vec<f32>> = corpus
        .par_chunks_exact(dim)
        .map(|row| {
            seeds
                .iter()
                .map(|seed| pipestream_search::exact_vectors::dot(row, seed))
                .collect()
        })
        .collect();
    let best: Vec<f32> = sims
        .iter()
        .map(|s| s.iter().copied().fold(f32::NEG_INFINITY, f32::max))
        .collect();
    let mut order: Vec<usize> = (0..sims.len()).collect();
    order.par_sort_unstable_by(|&a, &b| best[b].total_cmp(&best[a]).then(a.cmp(&b)));
    let mut groups: Vec<Vec<usize>> = vec![Vec::new(); shards];
    for i in order {
        let mut ranked: Vec<usize> = (0..shards).collect();
        ranked.sort_unstable_by(|&a, &b| sims[i][b].total_cmp(&sims[i][a]).then(a.cmp(&b)));
        let s = ranked
            .into_iter()
            .find(|&s| groups[s].len() < cap)
            .expect("the shards hold every row");
        groups[s].push(i);
    }
    for group in &mut groups {
        group.sort_unstable();
    }
    groups
}

fn clustered(corpus: &[f32], dim: usize, shards: usize) -> (Vec<f32>, Vec<usize>) {
    let n = corpus.len() / dim;
    let seeds: Vec<&[f32]> = (0..shards)
        .map(|s| &corpus[(s * n / shards) * dim..(s * n / shards + 1) * dim])
        .collect();
    let mut groups: Vec<Vec<usize>> = vec![Vec::new(); shards];
    for (i, row) in corpus.chunks_exact(dim).enumerate() {
        let best = (0..shards)
            .max_by(|&a, &b| {
                let sa = pipestream_search::exact_vectors::dot(row, seeds[a]);
                let sb = pipestream_search::exact_vectors::dot(row, seeds[b]);
                sa.total_cmp(&sb)
            })
            .unwrap();
        groups[best].push(i);
    }
    let mut out = Vec::with_capacity(corpus.len());
    let mut starts = vec![0];
    for group in groups {
        for i in group {
            out.extend_from_slice(&corpus[i * dim..(i + 1) * dim]);
        }
        starts.push(out.len() / dim);
    }
    (out, starts)
}

/// Rows regrouped so row `i` lands on shard `i % shards`.
fn round_robin(corpus: &[f32], dim: usize, shards: usize) -> (Vec<f32>, Vec<usize>) {
    let n = corpus.len() / dim;
    let mut out = Vec::with_capacity(corpus.len());
    let mut starts = vec![0];
    for s in 0..shards {
        for i in (s..n).step_by(shards) {
            out.extend_from_slice(&corpus[i * dim..(i + 1) * dim]);
        }
        starts.push(out.len() / dim);
    }
    (out, starts)
}
