//! A live floor never steers a pruning walk: whatever floors arrive, and
//! whenever they arrive, a shard reaches the same rows, and the live floor
//! only decides which of them leave.

use std::collections::BTreeMap;

use super::unlinked::SegmentStage;
use super::*;
use crate::segmented_vectors::SegmentedProvider;
use crate::segments::{SegmentCatalog, VectorLoad};
use crate::vector::{FloorPruneSpec, PatienceSpec, PatienceWindow, VectorStreamSummary};

const DIM: usize = 24;
const SEGMENT_ROWS: usize = 600;
const SEGMENTS: usize = 3;
const TAIL_ROWS: usize = 150;
const K: usize = 10;
const DEPTH: usize = 32;
/// Floor schedules tried per query and path.
const SCHEDULES: u64 = 24;

/// The most aggressive pruning the spec allows, so that later segments
/// prune against the local floor of the earlier ones.
const PRUNE: FloorPruneSpec = FloorPruneSpec {
    enabled: true,
    floor_k: K,
    share_ppm: 1_000_000,
    greediness_ppm: 1_000_000,
    clamp_min: 1,
};

/// Three linked segments and an unlinked live tail.
fn segmented_shard(tag: &str) -> (SegmentedProvider, Vec<f32>, PathBuf) {
    let total = SEGMENT_ROWS * SEGMENTS + TAIL_ROWS;
    let (vectors, queries) = corpus_with_queries(total, 8, DIM, 0x2510);
    let dir = temp_dir(tag);
    let catalog = SegmentCatalog::open_with(dir.join("catalog"), VectorLoad::Mapped).unwrap();
    let stage = SegmentStage {
        dir: &dir,
        vectors: &vectors,
        dim: DIM,
        cfg: config(BuildMode::FixedOrder),
        catalog: &catalog,
    };
    let mut set = None;
    for s in 0..SEGMENTS {
        let id = format!("seg-{s:04}");
        set = Some(stage.stage(&id, s as u64 + 1, s * SEGMENT_ROWS, SEGMENT_ROWS));
    }
    let set = set.unwrap();
    for s in 0..SEGMENTS {
        assert!(set.vector(s).unwrap().is_graph_linked());
    }
    let tail = HnswIndex::new(DIM, config(BuildMode::FixedOrder))
        .unwrap()
        .into_index();
    let mut provider = SegmentedProvider::open(set, tail).unwrap();
    let tail_start = SEGMENT_ROWS * SEGMENTS * DIM;
    provider.add(&vectors[tail_start..], DIM).unwrap();
    (provider, queries, dir)
}

fn pruning() -> VectorSearchOptions<'static> {
    VectorSearchOptions::new()
        .with_candidate_depth(DEPTH)
        .with_floor_prune(PRUNE)
}

fn hits(results: &crate::vector::VectorSearchResults) -> Vec<(i64, u32)> {
    results
        .slots_for_query(0)
        .iter()
        .zip(results.scores_for_query(0))
        .filter(|(&slot, _)| slot >= 0)
        .map(|(&slot, &score)| (slot, score.to_bits()))
        .collect()
}

/// Unary: a live floor anywhere from below the shard's k-th to above its
/// best only filters the baseline; the walk's work never changes.
fn unary_live_floor_only_filters(provider: &SegmentedProvider, query: &[f32], rng: &mut Rng) {
    let baseline = provider.search(query, K, pruning()).unwrap();
    let base_hits = hits(&baseline);
    assert_eq!(base_hits.len(), K);
    let lowest = f32::from_bits(base_hits[K - 1].1);
    let highest = f32::from_bits(base_hits[0].1);
    for _ in 0..SCHEDULES {
        let live = lowest - 0.05 + (highest - lowest + 0.1) * rng.unit() as f32;
        let filtered = provider
            .search(query, K, pruning().with_minimum_score(live))
            .unwrap();
        let expected: Vec<(i64, u32)> = base_hits
            .iter()
            .copied()
            .filter(|&(_, bits)| f32::from_bits(bits) >= live)
            .collect();
        assert_eq!(hits(&filtered), expected, "live floor {live}");
        assert_eq!(filtered.floor_pruned, baseline.floor_pruned);
        assert_eq!(filtered.tail_enumerated_rows, baseline.tail_enumerated_rows);
    }
}

/// One stream under a floor schedule: the rows it emitted, its summary and
/// the last floor raised.
struct Streamed {
    emitted: BTreeMap<i64, u32>,
    summary: VectorStreamSummary,
    last_floor: f32,
}

/// Raises the live floor to the next of `floors` at seeded random polls
/// and batches, skipping a floor now and then as a dropped message would.
struct Schedule<'a> {
    floors: &'a [f32],
    next: usize,
    last_floor: f32,
    rng: Option<&'a mut Rng>,
}

impl Schedule<'_> {
    fn poll(&mut self) -> VectorStreamControl {
        let Some(rng) = self.rng.as_deref_mut() else {
            return VectorStreamControl::Continue;
        };
        if self.next >= self.floors.len() || rng.next_u64() % 3 != 0 {
            return VectorStreamControl::Continue;
        }
        self.last_floor = self.floors[self.next];
        self.next += 1 + (rng.next_u64() % 2) as usize;
        VectorStreamControl::RaiseFloor(self.last_floor)
    }
}

/// Stream `query` with `options` under `floors` and a seeded schedule;
/// `None` never raises the floor.
fn stream(
    provider: &impl VectorProvider,
    query: &[f32],
    options: VectorSearchOptions<'_>,
    floors: Option<(&[f32], &mut Rng)>,
) -> Streamed {
    let mut emitted = BTreeMap::new();
    let (floors, rng) = match floors {
        Some((floors, rng)) => (floors, Some(rng)),
        None => (&[][..], None),
    };
    let schedule = std::cell::RefCell::new(Schedule {
        floors,
        next: 0,
        last_floor: f32::NEG_INFINITY,
        rng,
    });
    let summary = provider
        .search_streaming_controlled(
            query,
            options,
            &mut |batch| {
                for (&slot, &score) in batch.slots.iter().zip(batch.scores) {
                    assert!(
                        emitted.insert(slot, score.to_bits()).is_none(),
                        "row {slot} twice"
                    );
                }
                schedule.borrow_mut().poll()
            },
            &mut || schedule.borrow_mut().poll(),
        )
        .unwrap();
    assert!(summary.completed);
    Streamed {
        emitted,
        summary,
        last_floor: schedule.into_inner().last_floor,
    }
}

/// Streamed: whatever the floor schedule, the walks do the same work and
/// keep the same local floor, every emitted row is a baseline row with the
/// baseline score, and every baseline row at or above the last floor leaves.
fn streams_reach_the_same_rows_under_any_schedule(
    provider: &impl VectorProvider,
    query: &[f32],
    options: impl Fn() -> VectorSearchOptions<'static>,
    rng: &mut Rng,
) -> VectorStreamSummary {
    let baseline = stream(provider, query, options(), None);
    let floors = top_scores(&baseline);
    for schedule in 0..SCHEDULES {
        let run = stream(provider, query, options(), Some((&floors, rng)));
        let at = format!("schedule {schedule}, last floor {}", run.last_floor);
        assert_eq!(
            run.summary.units_scanned, baseline.summary.units_scanned,
            "{at}"
        );
        assert_eq!(
            run.summary.floor_pruned, baseline.summary.floor_pruned,
            "{at}"
        );
        assert_eq!(run.summary.end_reason, baseline.summary.end_reason, "{at}");
        assert_eq!(
            run.summary.patience_stopped, baseline.summary.patience_stopped,
            "{at}"
        );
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
    }
    baseline.summary
}

/// The best `4 K` distinct scores a stream emitted, lowest first: floors
/// from below the stream's `k`-th to its best row.
fn top_scores(streamed: &Streamed) -> Vec<f32> {
    let mut floors: Vec<f32> = streamed
        .emitted
        .values()
        .map(|&bits| f32::from_bits(bits))
        .collect();
    floors.sort_by(f32::total_cmp);
    floors.dedup();
    floors.split_off(floors.len().saturating_sub(4 * K))
}

#[test]
fn live_floors_filter_what_leaves_and_never_steer_the_walk() {
    let (provider, queries, dir) = segmented_shard("live-floor");
    let mut rng = Rng(0x2511);
    let mut pruned_walks = 0u32;
    for query in queries.as_chunks::<DIM>().0 {
        unary_live_floor_only_filters(&provider, query, &mut rng);
        let summary =
            streams_reach_the_same_rows_under_any_schedule(&provider, query, pruning, &mut rng);
        pruned_walks += summary.floor_pruned;
    }
    assert!(
        pruned_walks > 0,
        "no later segment pruned against the local floor, so nothing was tested"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Patience whose ascent gate binds: a walk may not count saturated hops
/// before it has scored far more rows than its beam holds.
const GATED_PATIENCE: PatienceSpec = PatienceSpec {
    saturation: 0.9,
    saturation_ppm: None,
    patience: 2,
    ascent_gate: 96,
    window: PatienceWindow::TopK,
};

fn gated_patience() -> VectorSearchOptions<'static> {
    VectorSearchOptions::new()
        .with_candidate_depth(DEPTH)
        .with_patience(GATED_PATIENCE)
}

/// Streamed patience never reads the live floor: its ascent gate holds the
/// same way whether a floor arrives early, late or never, so every walk
/// stops at the same hop under any schedule.
#[test]
fn streamed_patience_stops_at_the_same_hop_under_any_floor_schedule() {
    let (provider, queries, dir) = segmented_shard("live-floor-patience");
    let mut rng = Rng(0x2512);
    let mut stopped = 0u32;
    for query in queries.as_chunks::<DIM>().0 {
        let summary = streams_reach_the_same_rows_under_any_schedule(
            &provider,
            query,
            gated_patience,
            &mut rng,
        );
        stopped += summary.patience_stopped;
    }
    assert!(
        stopped > 0,
        "no walk stopped on patience, so nothing was tested"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// An enumerated stream that tracks its own k-th for later parts scores
/// every row at or above the prune floor, whatever the live floor lets
/// out: its local k-th never depends on when a floor arrived.
#[test]
fn an_enumerated_streams_local_kth_does_not_depend_on_the_live_floor() {
    let (vectors, queries) = corpus_with_queries(TAIL_ROWS * 4, 8, DIM, 0x2513);
    let mut tail = HnswIndex::new(DIM, config(BuildMode::FixedOrder)).unwrap();
    tail.add(&vectors, DIM).unwrap();
    assert!(!tail.is_graph_linked(), "an unlinked tail enumerates");
    let mut rng = Rng(0x2514);
    for query in queries.as_chunks::<DIM>().0 {
        let baseline = stream(&tail, query, pruning(), None);
        let kth = baseline.summary.local_kth.expect("the tail holds k rows");
        // Floors above the tail's own k-th: a prefilter that read them
        // would keep rows between the k-th and the floor from the count.
        let floors: Vec<f32> = top_scores(&baseline)
            .into_iter()
            .filter(|&floor| floor > kth)
            .collect();
        assert!(!floors.is_empty());
        for schedule in 0..SCHEDULES {
            let run = stream(&tail, query, pruning(), Some((&floors, &mut rng)));
            let at = format!("schedule {schedule}, last floor {}", run.last_floor);
            assert_eq!(
                run.summary.local_kth.map(f32::to_bits),
                Some(kth.to_bits()),
                "{at}"
            );
            assert_eq!(
                run.summary.units_scanned, baseline.summary.units_scanned,
                "{at}"
            );
        }
    }
}
