//! What the graph's links cost and buy. For each shard in
//! `PROFILE_GRAPH_SHARDS` (default `0`) of a [`ProfileData`] fleet, built
//! with `PROFILE_HNSW_M` and `PROFILE_HNSW_EFC`, it prints the build time
//! and image size, then for each `k` and beam (`PROFILE_BEAMS`, fractions
//! of `k`) the rows scored and recall@k against the shard's own exact top
//! `k`, averaged over the queries.

use std::time::Instant;

use pipestream_search::vector::{VectorSearchOptions, VectorStreamBatch, VectorStreamControl};

use super::profile_data::ProfileData;

fn env_list<T: std::str::FromStr>(name: &str) -> Option<Vec<T>> {
    std::env::var(name)
        .ok()
        .map(|v| v.split(',').filter_map(|b| b.trim().parse().ok()).collect())
}

#[test]
#[ignore = "a measurement, run by hand"]
fn stream_profile_graph() {
    let rows = env_list::<usize>("PROFILE_ROWS").map_or(125_000, |v| v[0]);
    let shards = env_list::<usize>("PROFILE_SHARDS").map_or(8, |v| v[0]);
    let queries_n = env_list::<usize>("PROFILE_QUERIES").map_or(200, |v| v[0]);
    let ks = env_list::<usize>("PROFILE_KS").unwrap_or_else(|| vec![100, 1_000, 10_000]);
    let beams = env_list::<f64>("PROFILE_BEAMS").unwrap_or_else(|| vec![1.0, 1.5, 2.0, 3.0, 4.0]);
    let list = env_list::<usize>("PROFILE_GRAPH_SHARDS").unwrap_or_else(|| vec![0]);
    let data = ProfileData::load(shards, rows, queries_n, 0x5EED_0041);
    let dim = data.dim;
    println!(
        "m {} efc {}, {queries_n} queries, {}",
        std::env::var("PROFILE_HNSW_M").unwrap_or_else(|_| "16".into()),
        std::env::var("PROFILE_HNSW_EFC").unwrap_or_else(|_| "200".into()),
        data.label
    );
    for &shard in &list {
        let started = Instant::now();
        let (index, built) = data.shard_index_timed(shard);
        let secs = started.elapsed().as_secs_f64();
        let shard_rows = data.shard_rows(shard);
        println!(
            "shard {shard}: {} rows, {} in {secs:.0} s (load {}), image {:.0} MB",
            shard_rows.len() / dim,
            if built { "built" } else { "loaded" },
            std::fs::read_to_string("/proc/loadavg")
                .unwrap_or_default()
                .split(' ')
                .next()
                .unwrap_or("?"),
            data.shard_image_bytes(shard) as f64 / 1e6
        );
        let exact = shard_exact(&data, shard, *ks.iter().max().unwrap());
        println!("k | beam | rows scored | recall@k");
        for &k in &ks {
            for &f in &beams {
                let depth = ((k as f64 * f).ceil() as usize).max(16);
                let (mut scored, mut recall) = (0f64, 0f64);
                for (q, truth) in data.queries.chunks_exact(dim).zip(&exact) {
                    let mut got: Vec<(i64, f32)> = Vec::new();
                    let summary = index
                        .try_search_streaming_controlled(
                            q,
                            VectorSearchOptions::new().with_candidate_depth(depth),
                            |b: &VectorStreamBatch<'_>| {
                                got.extend(b.slots.iter().copied().zip(b.scores.iter().copied()));
                                VectorStreamControl::Continue
                            },
                            || VectorStreamControl::Continue,
                        )
                        .unwrap();
                    got.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                    got.truncate(depth.min(k));
                    let want: std::collections::HashSet<i64> =
                        truth[..k].iter().map(|&r| r as i64).collect();
                    let found = got.iter().filter(|(s, _)| want.contains(s)).count();
                    scored += summary.units_scanned as f64;
                    recall += found as f64 / k as f64;
                }
                let n = queries_n as f64;
                println!("{k} | {depth} | {:.0} | {:.4}", scored / n, recall / n);
            }
        }
    }
}

/// The shard's exact top `kmax` for every query, row ids local.
fn shard_exact(data: &ProfileData, shard: usize, kmax: usize) -> Vec<Vec<u64>> {
    use rayon::prelude::*;
    let (dim, shard_rows) = (data.dim, data.shard_rows(shard));
    data.queries
        .par_chunks_exact(dim)
        .map(|q| {
            let mut s: Vec<(u64, f32)> = shard_rows
                .chunks_exact(dim)
                .enumerate()
                .map(|(i, r)| (i as u64, pipestream_search::exact_vectors::dot(r, q)))
                .collect();
            s.select_nth_unstable_by(kmax - 1, |a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            s.truncate(kmax);
            s.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            s.into_iter().map(|r| r.0).collect()
        })
        .collect()
}
