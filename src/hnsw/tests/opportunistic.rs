//! A walk that goes on past its deterministic end: set its opportunistic
//! rows aside and what is left is exactly the deterministic walk's answer,
//! under any live floor, with patience, filtered and across segments; the
//! opportunistic rows are new rows at the same floor, never steer a later
//! segment, and come back tagged; and since every deterministic walk
//! streams first, a stop during them costs no deterministic row.

use std::collections::BTreeSet;

use super::live_floor::{segmented_shard, stream, top_scores, SCHEDULES};
use super::*;
use crate::vector::{FloorPruneSpec, PatienceSpec, PatienceWindow, VectorSearchResults};

const DIM: usize = 24;
const ROWS: usize = 3_000;
const K: usize = 10;
/// The narrowest beam a search for `K` rows gets, 31 rows here, so the
/// deterministic walk holds few rows past `K`.
const DEPTH: usize = K;
/// The rank whose score is the prune floor: well past the beam, so rows the
/// deterministic walk pruned or never held can still meet it.
const FLOOR_RANK: usize = 60;
const HOPS: usize = 8;

const PRUNE: FloorPruneSpec = FloorPruneSpec {
    enabled: true,
    floor_k: K,
    share_ppm: 1_000_000,
    greediness_ppm: 1_000_000,
    clamp_min: 1,
};

const PATIENCE: PatienceSpec = PatienceSpec {
    saturation: 0.9,
    saturation_ppm: None,
    patience: 20,
    ascent_gate: 0,
    window: PatienceWindow::TopK,
};

fn pruning<'a>() -> VectorSearchOptions<'a> {
    VectorSearchOptions::new()
        .with_candidate_depth(DEPTH)
        .with_floor_prune(PRUNE)
}

/// The score at `FLOOR_RANK` of a deep unpruned search.
fn prune_floor(provider: &impl VectorProvider, query: &[f32]) -> f32 {
    let deep = VectorSearchOptions::new().with_candidate_depth(4 * FLOOR_RANK);
    let results = provider.search(query, FLOOR_RANK, deep).unwrap();
    results.scores_for_query(0)[FLOOR_RANK - 1]
}

fn hits(results: &VectorSearchResults) -> Vec<(i64, u32)> {
    results
        .slots_for_query(0)
        .iter()
        .zip(results.scores_for_query(0))
        .filter(|(&slot, _)| slot >= 0)
        .map(|(&slot, &score)| (slot, score.to_bits()))
        .collect()
}

/// Search with and without the opportunistic phase, under a live floor
/// when `live` is set: the deterministic rows and counters are the
/// baseline's, and the opportunistic rows are new rows, best first, at or
/// above both floors, scored as `score` scores them. Returns how many.
fn recovers_the_baseline<'a>(
    provider: &impl VectorProvider,
    query: &[f32],
    options: &impl Fn() -> VectorSearchOptions<'a>,
    (prune, live): (f32, Option<f32>),
    score: &impl Fn(i64) -> f32,
) -> usize {
    let with_live = |o: VectorSearchOptions<'a>| match live {
        Some(live) => o.with_minimum_score(live),
        None => o,
    };
    let baseline = provider
        .search(query, K, with_live(options().with_prune_floor(prune)))
        .unwrap();
    let walked = provider
        .search(
            query,
            K,
            with_live(
                options()
                    .with_prune_floor(prune)
                    .with_opportunistic_hops(HOPS),
            ),
        )
        .unwrap();
    let at = format!("prune floor {prune}, live floor {live:?}");
    assert_eq!(hits(&walked), hits(&baseline), "{at}");
    assert_eq!(walked.floor_pruned, baseline.floor_pruned, "{at}");
    assert_eq!(walked.patience_stopped, baseline.patience_stopped, "{at}");
    assert_eq!(walked.regimes, baseline.regimes, "{at}");
    assert_eq!(walked.parts, baseline.parts, "{at}");
    assert!(baseline.opportunistic_for_query(0).is_empty(), "{at}");
    let held: BTreeSet<i64> = hits(&baseline).iter().map(|&(slot, _)| slot).collect();
    let floor = live.map_or(prune, |live| live.max(prune));
    let rows = walked.opportunistic_for_query(0);
    let mut seen = BTreeSet::new();
    for pair in rows.windows(2) {
        assert!(pair[0].1 >= pair[1].1, "{at}: not best first");
    }
    for &(slot, s) in rows {
        assert!(seen.insert(slot), "{at}: row {slot} twice");
        assert!(!held.contains(&slot), "{at}: row {slot} is deterministic");
        assert!(s >= floor, "{at}: row {slot} at {s} below {floor}");
        assert_eq!(s.to_bits(), score(slot).to_bits(), "{at}: row {slot}");
    }
    rows.len()
}

/// Every query with no live floor, and with live floors from below the
/// prune floor to above the best row.
fn recovers_under_live_floors<'a>(
    provider: &impl VectorProvider,
    queries: &[f32],
    options: impl Fn() -> VectorSearchOptions<'a>,
    score: &impl Fn(&[f32], i64) -> f32,
    rng: &mut Rng,
) -> (usize, u32) {
    let (mut found, mut pruned) = (0, 0);
    for query in queries.as_chunks::<DIM>().0 {
        let prune = prune_floor(provider, query);
        let score = |slot| score(query, slot);
        found += recovers_the_baseline(provider, query, &options, (prune, None), &score);
        let baseline = provider
            .search(query, K, options().with_prune_floor(prune))
            .unwrap();
        pruned += baseline.floor_pruned;
        let best = baseline.scores_for_query(0)[0];
        for _ in 0..4 {
            let live = prune - 0.05 + (best - prune + 0.1) * rng.unit() as f32;
            recovers_the_baseline(provider, query, &options, (prune, Some(live)), &score);
        }
    }
    (found, pruned)
}

fn exact(vectors: &[f32]) -> impl Fn(&[f32], i64) -> f32 + '_ {
    move |query, slot| {
        let row = slot as usize;
        crate::exact_vectors::dot(&vectors[row * DIM..(row + 1) * DIM], query)
    }
}

#[test]
fn setting_opportunistic_rows_aside_gives_back_the_deterministic_answer() {
    let (vectors, queries) = corpus_with_queries(ROWS, 12, DIM, 0x2520);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let anchor = &queries[..DIM];
    let mask = region_mask(&vectors, DIM, anchor, 30);
    let score = exact(&vectors);
    let mut rng = Rng(0x2521);
    let plain = || pruning();
    let patient = || pruning().with_patience(PATIENCE);
    let aware = || {
        pruning()
            .with_allowlist(&mask)
            .with_filter_regime(FilterRegime::FilterAware)
    };
    let mut checked = 0;
    for (name, (found, pruned)) in [
        (
            "plain",
            recovers_under_live_floors(&index, &queries, plain, &score, &mut rng),
        ),
        (
            "patience",
            recovers_under_live_floors(&index, &queries, patient, &score, &mut rng),
        ),
        (
            "filter-aware",
            recovers_under_live_floors(&index, &queries, aware, &score, &mut rng),
        ),
    ] {
        assert!(pruned > 0, "{name}: no walk pruned, so nothing was tested");
        assert!(found > 0, "{name}: no walk found an opportunistic row");
        checked += 1;
    }
    assert_eq!(checked, 3);
}

#[test]
fn segments_keep_opportunistic_rows_out_of_the_floor_they_hand_on() {
    let (provider, queries, dir) = segmented_shard("opportunistic-segments");
    let mut rng = Rng(0x2522);
    let mut found = 0;
    for query in queries.as_chunks::<DIM>().0 {
        let prune = prune_floor(&provider, query);
        // Score each slot from the baseline's own exact scores: the provider
        // reports exact scores, so a row it reports twice must agree.
        let deep = provider
            .search(
                query,
                ROWS,
                VectorSearchOptions::new().with_candidate_depth(ROWS),
            )
            .unwrap();
        let known: std::collections::BTreeMap<i64, f32> = hits(&deep)
            .into_iter()
            .map(|(slot, bits)| (slot, f32::from_bits(bits)))
            .collect();
        let score = |slot: i64| known.get(&slot).copied().unwrap_or(f32::NAN);
        found += recovers_the_baseline(&provider, query, &pruning, (prune, None), &score);
        let live = prune + 0.02 * rng.unit() as f32;
        recovers_the_baseline(&provider, query, &pruning, (prune, Some(live)), &score);
    }
    assert!(found > 0, "no segment found an opportunistic row");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A stream told how many rows its reader keeps holds the tagged rows to the
/// floors alone: the same ones leave, also under the reader's last one kept.
#[test]
fn a_reader_that_keeps_few_rows_gets_every_opportunistic_one() {
    let (vectors, queries) = corpus_with_queries(ROWS, 12, DIM, 0x2520);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let mut found = 0;
    for query in queries.as_chunks::<DIM>().0 {
        let walked = || {
            let options = pruning().with_prune_floor(prune_floor(&index, query));
            options.with_opportunistic_hops(HOPS)
        };
        let every = stream(&index, query, walked(), None);
        let kept = stream(&index, query, walked().with_top_rows(1), None);
        assert_eq!(kept.opportunistic, every.opportunistic);
        assert!(kept.emitted.len() <= every.emitted.len());
        found += every.opportunistic.len();
    }
    assert!(found > 0, "no walk found an opportunistic row");
}

/// Streamed: whatever the live floor schedule, the untagged rows are the
/// baseline stream's rows under that schedule, the walks prune and end the
/// same way and hand on the same local floor, and the tagged rows are new
/// rows at or above the prune floor.
fn streams_recover_the_baseline(
    provider: &impl VectorProvider,
    query: &[f32],
    prune: f32,
    rng: &mut Rng,
) -> usize {
    let options = || pruning().with_prune_floor(prune);
    let baseline = stream(provider, query, options(), None);
    assert!(baseline.opportunistic.is_empty());
    let floors = top_scores(&baseline);
    // With no floor raised, the tagged rows are counted; a schedule may
    // raise the floor past every one of them before the phases run.
    let unraised = stream(
        provider,
        query,
        options().with_opportunistic_hops(HOPS),
        None,
    );
    assert_eq!(unraised.emitted, baseline.emitted);
    let found = unraised.opportunistic.len();
    for schedule in 0..SCHEDULES {
        let walked = options().with_opportunistic_hops(HOPS);
        let run = stream(provider, query, walked, Some((&floors, rng)));
        let at = format!("schedule {schedule}, last floor {}", run.last_floor);
        assert_eq!(
            run.summary.floor_pruned, baseline.summary.floor_pruned,
            "{at}"
        );
        assert_eq!(run.summary.end_reason, baseline.summary.end_reason, "{at}");
        assert_eq!(
            run.summary.local_kth.map(f32::to_bits),
            baseline.summary.local_kth.map(f32::to_bits),
            "{at}"
        );
        for (slot, bits) in &run.emitted {
            assert_eq!(baseline.emitted.get(slot), Some(bits), "{at}: row {slot}");
        }
        for (slot, &bits) in &baseline.emitted {
            if f32::from_bits(bits) >= run.last_floor {
                assert_eq!(run.emitted.get(slot), Some(&bits), "{at}: row {slot}");
            }
        }
        for (slot, &bits) in &run.opportunistic {
            assert!(!baseline.emitted.contains_key(slot), "{at}: row {slot}");
            assert!(f32::from_bits(bits) >= prune, "{at}: row {slot}");
        }
    }
    found
}

#[test]
fn streams_tag_opportunistic_rows_and_keep_the_deterministic_ones() {
    let (vectors, queries) = corpus_with_queries(ROWS, 6, DIM, 0x2523);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let (segmented, seg_queries, dir) = segmented_shard("opportunistic-streams");
    let mut rng = Rng(0x2524);
    let (mut single, mut parts) = (0, 0);
    for query in queries.as_chunks::<DIM>().0 {
        let prune = prune_floor(&index, query);
        single += streams_recover_the_baseline(&index, query, prune, &mut rng);
    }
    for query in seg_queries.as_chunks::<DIM>().0 {
        let prune = prune_floor(&segmented, query);
        parts += streams_recover_the_baseline(&segmented, query, prune, &mut rng);
    }
    assert!(single > 0, "no single-image stream tagged a row");
    assert!(parts > 0, "no segmented stream tagged a row");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn an_opportunistic_bound_needs_a_pruning_walk_and_at_least_one_hop() {
    let (vectors, queries) = corpus_with_queries(ROWS, 1, DIM, 0x2525);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let query = &queries[..DIM];
    let refused =
        |options: VectorSearchOptions<'_>| index.search(query, K, options).unwrap_err().to_string();
    assert!(refused(pruning().with_opportunistic_hops(0)).contains("at least 1"));
    let no_prune = VectorSearchOptions::new()
        .with_candidate_depth(DEPTH)
        .with_opportunistic_hops(HOPS);
    assert!(refused(no_prune).contains("requires enabled floor pruning"));
    let off = pruning()
        .with_floor_prune(FloorPruneSpec {
            enabled: false,
            ..PRUNE
        })
        .with_opportunistic_hops(HOPS);
    assert!(refused(off).contains("requires enabled floor pruning"));
    let err = index
        .search_with_stats(query, K, DEPTH, pruning().with_opportunistic_hops(HOPS))
        .unwrap_err();
    assert!(err.to_string().contains("no opportunistic rows"));
}

/// A stream that answers `Stop` on control poll `stop_at` (counting from
/// 1), or never: the deterministic rows, the opportunistic rows, the
/// summary and how many polls it took.
struct Stopped {
    emitted: std::collections::BTreeMap<i64, u32>,
    opportunistic: usize,
    summary: crate::vector::VectorStreamSummary,
    polls: usize,
}

fn stop_at(
    provider: &impl VectorProvider,
    query: &[f32],
    options: VectorSearchOptions<'_>,
    stop_at: Option<usize>,
) -> Stopped {
    let mut emitted = std::collections::BTreeMap::new();
    let mut opportunistic = 0;
    let polls = std::cell::Cell::new(0usize);
    let summary = provider
        .search_streaming_controlled(
            query,
            options,
            &mut |batch| {
                if batch.opportunistic {
                    opportunistic += batch.slots.len();
                } else {
                    for (&slot, &score) in batch.slots.iter().zip(batch.scores) {
                        emitted.insert(slot, score.to_bits());
                    }
                }
                VectorStreamControl::Continue
            },
            &mut || {
                polls.set(polls.get() + 1);
                if stop_at == Some(polls.get()) {
                    VectorStreamControl::Stop
                } else {
                    VectorStreamControl::Continue
                }
            },
        )
        .unwrap();
    Stopped {
        emitted,
        opportunistic,
        summary,
        polls: polls.get(),
    }
}

/// A stop past the end of the last walk's deterministic walk cuts only
/// opportunistic rows: the stream still reports itself completed, with the
/// deterministic walk's end, local floor and every deterministic row.
fn assert_late_stop_kept(late: &Stopped, baseline: &Stopped, full: &Stopped) {
    assert!(late.summary.completed);
    assert_eq!(late.summary.end_reason, baseline.summary.end_reason);
    assert_eq!(
        late.summary.local_kth.map(f32::to_bits),
        baseline.summary.local_kth.map(f32::to_bits)
    );
    assert_eq!(late.summary.floor_pruned, baseline.summary.floor_pruned);
    assert_eq!(late.emitted, baseline.emitted);
    assert!(late.opportunistic <= full.opportunistic);
}

/// Every deterministic walk streams before any opportunistic phase: a stop
/// on the first poll after the last deterministic walk keeps the whole
/// deterministic answer, and a stop on that walk's last poll abandons the
/// scan. Returns whether any walk went past its end.
fn a_late_stop_keeps_the_deterministic_answer(
    index: &impl VectorProvider,
    query: &[f32],
    prune: f32,
) -> bool {
    let options = || pruning().with_prune_floor(prune);
    let baseline = stop_at(index, query, options(), None);
    let walked = || options().with_opportunistic_hops(HOPS);
    let full = stop_at(index, query, walked(), None);
    if full.polls <= baseline.polls {
        return false;
    }
    let late = stop_at(index, query, walked(), Some(baseline.polls + 1));
    assert_late_stop_kept(&late, &baseline, &full);
    let early = stop_at(index, query, walked(), Some(baseline.polls));
    assert!(
        !early.summary.completed,
        "a stop inside the walk completed it"
    );
    true
}

#[test]
fn a_stop_past_the_deterministic_end_never_costs_a_deterministic_row() {
    let (vectors, queries) = corpus_with_queries(ROWS, 6, DIM, 0x2527);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let mut walked_on = 0;
    for query in queries.as_chunks::<DIM>().0 {
        let prune = prune_floor(&index, query);
        walked_on += usize::from(a_late_stop_keeps_the_deterministic_answer(
            &index, query, prune,
        ));
    }
    assert!(walked_on > 0, "no walk went past its end");
}

/// The phase takes at most the bound's expansions, and one
/// more is taken when the bound allows it.
#[test]
fn an_opportunistic_phase_keeps_to_its_bound() {
    let (vectors, queries) = corpus_with_queries(ROWS, 6, DIM, 0x2527);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let mut reached = 0;
    for query in queries.as_chunks::<DIM>().0 {
        let options = || pruning().with_prune_floor(prune_floor(&index, query));
        let baseline = stop_at(&index, query, options(), None).polls;
        for hops in [1, 2, HOPS] {
            let walked = options().with_opportunistic_hops(hops);
            let extra = stop_at(&index, query, walked, None).polls - baseline;
            assert!(extra <= hops, "{extra} expansions past a bound of {hops}");
            reached += usize::from(extra == hops);
        }
    }
    assert!(reached > 0, "no walk reached its bound");
}

/// A stop in the first of two queries' phases leaves the second
/// query unanswered, so the stream must not report itself completed.
#[test]
fn a_late_stop_before_the_last_query_abandons_the_stream() {
    let (vectors, queries) = corpus_with_queries(ROWS, 6, DIM, 0x2527);
    let index = built(&vectors, DIM, BuildMode::FixedOrder);
    let mut tested = 0;
    for query in queries.as_chunks::<DIM>().0 {
        let options = || pruning().with_prune_floor(prune_floor(&index, query));
        let walked = || options().with_opportunistic_hops(HOPS);
        let baseline = stop_at(&index, query, options(), None).polls;
        if stop_at(&index, query, walked(), None).polls <= baseline {
            continue;
        }
        let two = [query.as_slice(), query.as_slice()].concat();
        let stopped = stop_at(&index, &two, walked(), Some(baseline + 1));
        assert!(
            !stopped.summary.completed,
            "the second query was never answered"
        );
        assert_eq!(
            stopped.polls,
            baseline + 1,
            "the walk went on after the stop"
        );
        tested += 1;
    }
    assert!(tested > 0, "no walk went past its end");
}
