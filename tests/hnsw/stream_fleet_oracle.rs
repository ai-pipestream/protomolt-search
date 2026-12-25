//! Equal-recall comparison of how a fleet sizes each shard's walk, run in
//! one process over every shard of a [`ProfileData`] fleet. For each `k`
//! and query it prints, per strategy, the rows scored summed over the
//! shards, the busiest shard's rows, and recall of the whole merged answer
//! against the exact global top `k`:
//!
//! - `full`: every shard walks a beam of `k`.
//! - `beam k*f`: every shard walks a beam of `k*f` (`PROFILE_BEAMS`).
//! - `share`: every shard walks `k*p + lambda*sqrt(k*p*(1-p))`
//!   (`PROFILE_LAMBDA`, default 3), `p = 1/shards`.
//! - `share+second`: `share`, then every shard whose share beam came back
//!   full of rows at or above the merged k-th walks again at `k`.
//! - `share+cutoff`: `share` sets the merged k-th; every shard then walks
//!   a full beam that starts with that cutoff and prunes against it (the
//!   trial's share-first walk, so its first phase is the share beam, run
//!   with the cutoff held back). Needs `PROTOMOLT_TRIAL_SHARE_FIRST_LAMBDA`
//!   equal to `PROFILE_LAMBDA`, `PROTOMOLT_TRIAL_SHARE_FIRST_HOLD_FLOOR` and
//!   `PROTOMOLT_TRIAL_LIVE_PRUNE_G` set by the caller.
//!
//! Each shard returns its best `depth` rows, as a unary search would.

use std::collections::HashSet;

use pipestream_search::vector::{
    FloorPruneSpec, VectorIndex, VectorSearchOptions, VectorStreamBatch, VectorStreamControl,
};

use super::profile_data::ProfileData;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_list<T: std::str::FromStr>(name: &str) -> Option<Vec<T>> {
    std::env::var(name)
        .ok()
        .map(|v| v.split(',').filter_map(|b| b.trim().parse().ok()).collect())
}

/// One shard's walk: its best `depth` rows as (global row, score), and the
/// rows it scored.
fn walk(
    index: &VectorIndex,
    base: usize,
    q: &[f32],
    depth: usize,
    options: VectorSearchOptions<'_>,
) -> (Vec<(u64, f32)>, (usize, f64)) {
    let mut got: Vec<(u64, f32)> = Vec::new();
    let started = std::time::Instant::now();
    let summary = index
        .try_search_streaming_controlled(
            q,
            options.with_candidate_depth(depth),
            |b: &VectorStreamBatch<'_>| {
                for (&slot, &score) in b.slots.iter().zip(b.scores) {
                    if slot >= 0 {
                        got.push((slot as u64 + base as u64, score));
                    }
                }
                VectorStreamControl::Continue
            },
            || VectorStreamControl::Continue,
        )
        .unwrap();
    let ms = started.elapsed().as_secs_f64() * 1e3;
    got.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    got.dedup_by_key(|r| r.0);
    // A shard sends every row its beam holds, past `depth` too.
    (got, (summary.units_scanned, ms))
}

/// The merged top `k` of every shard's rows.
fn merged(rows: &[Vec<(u64, f32)>], k: usize) -> Vec<(u64, f32)> {
    let mut all: Vec<(u64, f32)> = rows.iter().flatten().copied().collect();
    all.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    all.truncate(k);
    all
}

#[derive(Default, Clone)]
struct Tally {
    rows: f64,
    busiest: f64,
    busiest_ms: f64,
    total_ms: f64,
    recall: f64,
    /// Recall of each query, for the worst tenth.
    per_query: Vec<f64>,
    second_shards: f64,
}

impl Tally {
    fn add(&mut self, work: &[(usize, f64)], answer: &[(u64, f32)], truth: &HashSet<u64>) {
        self.rows += work.iter().map(|w| w.0).sum::<usize>() as f64;
        self.busiest += work.iter().map(|w| w.0).max().unwrap_or(0) as f64;
        self.busiest_ms += work.iter().map(|w| w.1).fold(0.0, f64::max);
        self.total_ms += work.iter().map(|w| w.1).sum::<f64>();
        let found = answer.iter().filter(|(id, _)| truth.contains(id)).count();
        let r = found as f64 / truth.len().max(1) as f64;
        self.recall += r;
        self.per_query.push(r);
    }

    /// Mean recall of the worst tenth of the queries, and the lowest.
    fn worst_tenth(&self) -> (f64, f64) {
        let mut v = self.per_query.clone();
        v.sort_by(f64::total_cmp);
        let n = (v.len() / 10).max(1).min(v.len());
        let mean = v[..n].iter().sum::<f64>() / n.max(1) as f64;
        (mean, v.first().copied().unwrap_or(0.0))
    }
}

#[test]
#[ignore = "a measurement, run by hand"]
fn stream_profile_fleet_oracle() {
    let rows = env_usize("PROFILE_ROWS", 125_000);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let queries_n = env_usize("PROFILE_QUERIES", 200);
    let lambda: f64 = std::env::var("PROFILE_LAMBDA")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3.0);
    let ks = env_list::<usize>("PROFILE_KS").unwrap_or_else(|| vec![100, 1_000, 10_000]);
    let beams = env_list::<f64>("PROFILE_BEAMS").unwrap_or_default();
    let cutoff_on = std::env::var("PROTOMOLT_TRIAL_SHARE_FIRST_LAMBDA").is_ok();
    // The spare a walk needs for what the graph misses: c*sqrt(shard rows),
    // with c from PROTOMOLT_TRIAL_SHARE_FIRST_SPARE (the walk reads it too).
    // Every walk already keeps the index's own spare (k + 0.4*sqrt(rows));
    // this is extra on top of it, zero unless asked for.
    let spare_c: f64 = std::env::var("PROFILE_EXTRA_SPARE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0);
    let data = ProfileData::load(shards, rows, queries_n, 0x5EED_0031);
    let dim = data.dim;
    let indexes: Vec<VectorIndex> = (0..shards).map(|s| data.shard_index(s)).collect();
    let sizes: Vec<usize> = (0..shards)
        .map(|s| data.starts[s + 1] - data.starts[s])
        .collect();
    let spare: Vec<usize> = sizes
        .iter()
        .map(|&n| (spare_c * (n as f64).sqrt()).ceil() as usize)
        .collect();
    println!(
        "{shards} shards, sizes {sizes:?}, {queries_n} queries, lambda {lambda}, spare {spare_c}*sqrt(rows) = {spare:?}, {}",
        data.label
    );
    let p = 1.0 / shards as f64;
    for &k in &ks {
        let kp = k as f64 * p;
        let share = ((kp + lambda * (kp * (1.0 - p)).sqrt()).ceil() as usize).clamp(16, k.max(16));
        let mut names: Vec<String> = vec!["plain (k + index spare)".into(), "plain + extra spare".into()];
        names.extend(beams.iter().map(|f| format!("beam k*{f} + spare")));
        names.push(format!("share ({share}) + spare"));
        names.push("share + spare, repeat pass".into());
        if cutoff_on {
            names.push("share + spare, then cutoff".into());
        }
        let mut tallies = vec![Tally::default(); names.len()];
        let mut share_of_answer = vec![0f64; shards];
        for q in data.queries.chunks_exact(dim) {
            let exact = data.exact_top(q, k);
            let truth: HashSet<u64> = exact.iter().map(|r| r.0).collect();
            for (id, _) in &exact {
                let s = data.starts.partition_point(|&st| st <= *id as usize) - 1;
                share_of_answer[s] += 1.0 / k as f64;
            }
            let run_all =
                |depth: &dyn Fn(usize) -> usize| -> (Vec<Vec<(u64, f32)>>, Vec<(usize, f64)>) {
                    (0..shards)
                        .map(|s| {
                            walk(
                                &indexes[s],
                                data.starts[s],
                                q,
                                depth(s),
                                VectorSearchOptions::new(),
                            )
                        })
                        .unzip()
                };
            let mut t = 0;
            let (r, sc) = run_all(&|_| k);
            tallies[t].add(&sc, &merged(&r, k), &truth);
            t += 1;
            let (r, sc) = run_all(&|s| k + spare[s]);
            tallies[t].add(&sc, &merged(&r, k), &truth);
            t += 1;
            for &f in &beams {
                let (r, sc) = run_all(&|s| ((k as f64 * f).ceil() as usize).max(16) + spare[s]);
                tallies[t].add(&sc, &merged(&r, k), &truth);
                t += 1;
            }
            let (share_rows, share_scored) = run_all(&|s| share + spare[s]);
            let share_answer = merged(&share_rows, k);
            tallies[t].add(&share_scored, &share_answer, &truth);
            t += 1;
            // PROFILE_FLOOR_EXACT: the exact k-th score, the highest floor a
            // coordinator can ever hold, as when every other shard finished
            // long before this one.
            let kth = if std::env::var("PROFILE_FLOOR_EXACT").is_ok() {
                exact.last().map_or(f32::NEG_INFINITY, |r| r.1)
            } else if share_answer.len() >= k {
                share_answer[k - 1].1
            } else {
                f32::NEG_INFINITY
            };
            // Second pass: shards whose share beam is full of competitive rows.
            let mut rows2 = share_rows.clone();
            let mut scored2 = share_scored.clone();
            let mut again = 0usize;
            for s in 0..shards {
                let full = share_rows[s].len() >= (share + spare[s]).min(sizes[s]);
                let worst = share_rows[s].last().map_or(f32::NEG_INFINITY, |r| r.1);
                if full && worst >= kth && share < k {
                    let (r, sc) = walk(
                        &indexes[s],
                        data.starts[s],
                        q,
                        k + spare[s],
                        VectorSearchOptions::new(),
                    );
                    rows2[s] = r;
                    scored2[s].0 += sc.0;
                    scored2[s].1 += sc.1;
                    again += 1;
                }
            }
            tallies[t].add(&scored2, &merged(&rows2, k), &truth);
            tallies[t].second_shards += again as f64;
            t += 1;
            if cutoff_on {
                let (r, sc): (Vec<_>, Vec<_>) = (0..shards)
                    .map(|s| {
                        let mut options =
                            VectorSearchOptions::new().with_floor_prune(FloorPruneSpec {
                                enabled: true,
                                floor_k: k,
                                share_ppm: (p * 1e6) as u32,
                                greediness_ppm: 0,
                                clamp_min: env_usize("PROFILE_CLAMP_MIN", 16),
                            });
                        if kth.is_finite() {
                            options = options.with_initial_threshold(kth.next_down());
                        }
                        walk(&indexes[s], data.starts[s], q, k + spare[s], options)
                    })
                    .unzip();
                if std::env::var("PROFILE_DEBUG").is_ok() {
                    let alone = merged(&r, k);
                    let found = alone.iter().filter(|(id, _)| truth.contains(id)).count();
                    eprintln!(
                        "debug k {k} kth {kth} share scored {share_scored:?} cutoff scored {sc:?} \
                         sent {:?} recall alone {found}/{}",
                        r.iter().map(Vec::len).collect::<Vec<_>>(),
                        truth.len()
                    );
                }
                // With the floor held back, each walk's first phase is the
                // share beam itself and sends every row it scores, so its
                // rows and cost are already in `r` and `sc`.
                tallies[t].add(&sc, &merged(&r, k), &truth);
            }
        }
        println!(
            "-- k {k}: parked candidates that came back so far: {}",
            pipestream_search::hnsw::trial_unparked()
        );
        let n = queries_n as f64;
        let spread: Vec<String> = share_of_answer
            .iter()
            .map(|v| format!("{:.2}", v / n))
            .collect();
        println!(
            "-- k {k}: mean share of the exact answer per shard [{}]",
            spread.join(" ")
        );
        println!(
            "strategy | rows scored, all shards | busiest shard | recall@k | worst 10% | lowest | busiest shard ms | shards walking again"
        );
        for (name, tally) in names.iter().zip(&tallies) {
            let (worst, lowest) = tally.worst_tenth();
            println!(
                "{name} | {:.0} | {:.0} | {:.4} | {worst:.4} | {lowest:.4} | {:.2} | {:.2}",
                tally.rows / n,
                tally.busiest / n,
                tally.recall / n,
                tally.busiest_ms / n,
                tally.second_shards / n
            );
        }
    }
}
