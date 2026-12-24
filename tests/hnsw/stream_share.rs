//! Not a test of behavior: what beam a shard needs for its share of a
//! fleet's top k. A fleet of `PROFILE_SHARDS` equal shards holds about
//! `k / shards` of the global top `k` per shard; this measures one shard
//! (`PROFILE_ROWS` rows) walking at beams from that share up to `k`, and
//! reports, per beam, the time, rows scored, and recall of the shard's
//! exact top `m` (its true share of each query's global top `k`).
//! `cargo test --release --test hnsw stream_profile_share -- --ignored --nocapture --test-threads=1`

use super::*;
use pipestream_search::vector::VectorSearchOptions;
use std::collections::HashSet;
use std::time::Instant;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
#[ignore = "a measurement, run by hand"]
fn stream_profile_share() {
    let rows = env_usize("PROFILE_ROWS", 125_000);
    let dim = env_usize("PROFILE_DIM", 32);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let queries_n = env_usize("PROFILE_QUERIES", 30);
    let corpus = unit_vectors(rows, dim, 0x5EED_0011);
    let mut index = VectorIndex::create(HNSW, dim, 8).unwrap();
    index.add(&corpus, dim).unwrap();
    index.prepare().unwrap();
    let queries = unit_vectors(queries_n, dim, 0x5EED_0012);
    println!("one shard of {rows} rows, {dim} dims, as 1 of {shards}");
    println!("k | share m | rows returned | beam | ms/query | recall of shard top m");
    for k in [100usize, 1_000, 10_000] {
        let m = k.div_ceil(shards);
        let p = 1.0 / shards as f64;
        let sigma = (k as f64 * p * (1.0 - p)).sqrt();
        let lucene = (k as f64 * p + 3.0 * sigma).ceil() as usize;
        let mut beams = vec![lucene, 2 * lucene, 4 * lucene, k];
        beams.sort_unstable();
        beams.dedup();
        for beam in beams.into_iter().filter(|&b| b <= k) {
            let (mut ms, mut recall) = (0.0, 0.0);
            for pass in 0..2 {
                for q in queries.chunks_exact(dim) {
                    let started = Instant::now();
                    let r = index
                        .try_search(
                            q,
                            lucene,
                            VectorSearchOptions::new().with_candidate_depth(beam),
                        )
                        .unwrap();
                    let t = started.elapsed().as_secs_f64() * 1e3;
                    if pass == 1 {
                        ms += t;
                        let mut exact: Vec<(usize, f32)> = corpus
                            .chunks_exact(dim)
                            .enumerate()
                            .map(|(i, row)| (i, pipestream_search::exact_vectors::dot(row, q)))
                            .collect();
                        exact.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                        let truth: HashSet<i64> =
                            exact[..m].iter().map(|(i, _)| *i as i64).collect();
                        let found = r.slots.iter().filter(|s| truth.contains(s)).count();
                        recall += found as f64 / m as f64;
                    }
                }
            }
            let n = queries_n as f64;
            println!(
                "{k} | {m} | {lucene} | {beam} | {:.2} | {:.4}",
                ms / n,
                recall / n
            );
        }
    }
}
