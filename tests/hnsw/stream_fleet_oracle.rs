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
//!
//! `PROFILE_KEEP` (a fraction) filters every walk and the exact answer to
//! the rows a filter keeps: scattered rows, or with `PROFILE_KEEP_RUNS`
//! whole runs of 1,000 neighboring rows, which in the court corpus are
//! mostly the same few documents.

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

/// Rows and work of one walk per shard.
type Walked = (Vec<Vec<(u64, f32)>>, Vec<(usize, f64)>);

/// The shards of a [`ProfileData`] fleet, each walked in this process.
struct Fleet {
    data: ProfileData,
    indexes: Vec<VectorIndex>,
    sizes: Vec<usize>,
    /// Per shard, the extra spare `c*sqrt(shard rows)` (`PROFILE_EXTRA_SPARE`).
    spare: Vec<usize>,
    /// Per shard, the rows a filter keeps (`PROFILE_KEEP`); empty for none.
    masks: Vec<Vec<bool>>,
}

/// Whether a filter keeping the fraction `keep` keeps global row `row`:
/// scattered, or by runs of 1,000 rows when `runs`.
fn kept(row: usize, keep: f64, runs: bool) -> bool {
    let key = if runs { row / 1_000 } else { row } as u64;
    let mut h = key.wrapping_add(0x9E37_79B9_7F4A_7C15);
    h = (h ^ (h >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    h ^= h >> 31;
    (h % 1_000_000) < (keep * 1e6) as u64
}

/// The `PROFILE_KEEP` filter: the fraction kept and whether by runs.
fn env_keep() -> Option<(f64, bool)> {
    let keep = std::env::var("PROFILE_KEEP").ok()?.parse().ok()?;
    Some((keep, std::env::var("PROFILE_KEEP_RUNS").is_ok()))
}

impl Fleet {
    fn shards(&self) -> usize {
        self.indexes.len()
    }

    /// Shard `s`'s search options: its filter, when there is one.
    fn options(&self, s: usize) -> VectorSearchOptions<'_> {
        match self.masks.get(s) {
            Some(mask) => VectorSearchOptions::new().with_allowlist(mask),
            None => VectorSearchOptions::new(),
        }
    }

    /// The exact top `k`, of the rows the filter keeps when there is one.
    fn exact_top(&self, q: &[f32], k: usize) -> Vec<(u64, f32)> {
        match env_keep() {
            Some((keep, runs)) => self.data.exact_top_where(q, k, &|i| kept(i, keep, runs)),
            None => self.data.exact_top(q, k),
        }
    }

    /// Every shard walked at the beam `depth` gives it, with no floor.
    fn run_all(&self, q: &[f32], depth: &dyn Fn(usize) -> usize) -> Walked {
        (0..self.shards())
            .map(|s| {
                let base = self.data.starts[s];
                walk(&self.indexes[s], base, q, depth(s), self.options(s))
            })
            .unzip()
    }

    /// The share pass again, with every shard whose share beam came back
    /// full of rows at or above `kth` walked again at `k`; and how many.
    fn repeat_pass(
        &self,
        q: &[f32],
        (k, share, kth): (usize, usize, f32),
        first: &Walked,
    ) -> (Walked, usize) {
        let (mut rows, mut scored) = first.clone();
        let mut again = 0usize;
        for s in 0..self.shards() {
            let full = first.0[s].len() >= (share + self.spare[s]).min(self.sizes[s]);
            let worst = first.0[s].last().map_or(f32::NEG_INFINITY, |r| r.1);
            if full && worst >= kth && share < k {
                let base = self.data.starts[s];
                let (r, sc) = walk(
                    &self.indexes[s],
                    base,
                    q,
                    k + self.spare[s],
                    self.options(s),
                );
                rows[s] = r;
                scored[s].0 += sc.0;
                scored[s].1 += sc.1;
                again += 1;
            }
        }
        ((rows, scored), again)
    }

    /// Every shard's full walk under the cutoff `kth`: the trial's
    /// share-first walk, whose first phase is the share beam itself, run
    /// with the cutoff held back and sending every row it scores.
    fn cutoff_pass(&self, q: &[f32], k: usize, kth: f32) -> Walked {
        let share_ppm = (1e6 / self.shards() as f64) as u32;
        (0..self.shards())
            .map(|s| {
                let mut options = self.options(s).with_floor_prune(FloorPruneSpec {
                    enabled: true,
                    floor_k: k,
                    share_ppm,
                    greediness_ppm: 0,
                    clamp_min: env_usize("PROFILE_CLAMP_MIN", 16),
                });
                if kth.is_finite() {
                    options = options.with_initial_threshold(kth.next_down());
                }
                walk(
                    &self.indexes[s],
                    self.data.starts[s],
                    q,
                    k + self.spare[s],
                    options,
                )
            })
            .unzip()
    }
}

/// The floor the cutoff walks start from: the merged k-th of the share
/// pass, or with `PROFILE_FLOOR_EXACT` the exact k-th score, the highest
/// floor a coordinator can ever hold, as when every other shard finished
/// long before this one.
fn cutoff_floor(exact: &[(u64, f32)], share_answer: &[(u64, f32)], k: usize) -> f32 {
    if std::env::var("PROFILE_FLOOR_EXACT").is_ok() {
        exact.last().map_or(f32::NEG_INFINITY, |r| r.1)
    } else if share_answer.len() >= k {
        share_answer[k - 1].1
    } else {
        f32::NEG_INFINITY
    }
}

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
#[ignore = "a measurement, run by hand"]
fn stream_profile_fleet_oracle() {
    let rows = env_usize("PROFILE_ROWS", 125_000);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let queries_n = env_usize("PROFILE_QUERIES", 200);
    let lambda = env_f64("PROFILE_LAMBDA", 3.0);
    let ks = env_list::<usize>("PROFILE_KS").unwrap_or_else(|| vec![100, 1_000, 10_000]);
    let beams = env_list::<f64>("PROFILE_BEAMS").unwrap_or_default();
    // The spare a walk needs for what the graph misses: c*sqrt(shard rows).
    // Every walk already keeps the index's own spare (k + 0.4*sqrt(rows));
    // this is extra on top of it, zero unless asked for.
    let spare_c = env_f64("PROFILE_EXTRA_SPARE", 0.0);
    let data = ProfileData::load(shards, rows, queries_n, 0x5EED_0031);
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
    let masks: Vec<Vec<bool>> = match env_keep() {
        Some((keep, runs)) => {
            println!(
                "filter keeps {keep} of the rows, {}",
                if runs {
                    "by runs of 1,000"
                } else {
                    "scattered"
                }
            );
            (0..shards)
                .map(|s| {
                    (data.starts[s]..data.starts[s + 1])
                        .map(|i| kept(i, keep, runs))
                        .collect()
                })
                .collect()
        }
        None => Vec::new(),
    };
    let fleet = Fleet {
        data,
        indexes,
        sizes,
        spare,
        masks,
    };
    for &k in &ks {
        oracle_k(&fleet, k, lambda, &beams);
    }
}

/// Every strategy at `k` over every query, then its line.
fn oracle_k(fleet: &Fleet, k: usize, lambda: f64, beams: &[f64]) {
    let (data, spare) = (&fleet.data, &fleet.spare);
    let p = 1.0 / fleet.shards() as f64;
    let kp = k as f64 * p;
    let share = ((kp + lambda * (kp * (1.0 - p)).sqrt()).ceil() as usize).clamp(16, k.max(16));
    let cutoff_on = std::env::var("PROTOMOLT_TRIAL_SHARE_FIRST_LAMBDA").is_ok();
    let mut names: Vec<String> = vec![
        "plain (k + index spare)".into(),
        "plain + extra spare".into(),
    ];
    names.extend(beams.iter().map(|f| format!("beam k*{f} + spare")));
    names.push(format!("share ({share}) + spare"));
    names.push("share + spare, repeat pass".into());
    if cutoff_on {
        names.push("share + spare, then cutoff".into());
    }
    let mut tallies = vec![Tally::default(); names.len()];
    let mut share_of_answer = vec![0f64; fleet.shards()];
    for q in data.queries.chunks_exact(data.dim) {
        let exact = fleet.exact_top(q, k);
        let truth: HashSet<u64> = exact.iter().map(|r| r.0).collect();
        for (id, _) in &exact {
            let s = data.starts.partition_point(|&st| st <= *id as usize) - 1;
            share_of_answer[s] += 1.0 / k as f64;
        }
        let mut runs: Vec<Walked> = vec![
            fleet.run_all(q, &|_| k),
            fleet.run_all(q, &|s| k + spare[s]),
        ];
        for &f in beams {
            runs.push(fleet.run_all(q, &|s| ((k as f64 * f).ceil() as usize).max(16) + spare[s]));
        }
        let first = fleet.run_all(q, &|s| share + spare[s]);
        let kth = cutoff_floor(&exact, &merged(&first.0, k), k);
        let (second, again) = fleet.repeat_pass(q, (k, share, kth), &first);
        runs.push(first);
        runs.push(second);
        if cutoff_on {
            runs.push(fleet.cutoff_pass(q, k, kth));
        }
        for (tally, (r, sc)) in tallies.iter_mut().zip(&runs) {
            tally.add(sc, &merged(r, k), &truth);
        }
        tallies[beams.len() + 3].second_shards += again as f64;
    }
    print_oracle_k(
        k,
        data.queries.len() / data.dim,
        &share_of_answer,
        &names,
        &tallies,
    );
}

fn print_oracle_k(
    k: usize,
    queries_n: usize,
    share_of_answer: &[f64],
    names: &[String],
    tallies: &[Tally],
) {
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
    for (name, tally) in names.iter().zip(tallies) {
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
