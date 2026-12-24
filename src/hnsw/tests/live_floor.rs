//! A live floor never steers a pruning walk: whatever floors arrive, and
//! whenever they arrive, a shard reaches the same rows, and the live floor
//! only decides which of them leave.

use std::collections::BTreeMap;

use super::unlinked::SegmentStage;
use super::*;
use crate::segmented_vectors::SegmentedProvider;
use crate::segments::{SegmentCatalog, VectorLoad};
use crate::vector::{FloorPruneSpec, VectorStreamSummary};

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

/// Stream `query` under `floors` and a seeded schedule; `None` never
/// raises the floor.
fn stream(
    provider: &SegmentedProvider,
    query: &[f32],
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
            pruning(),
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
    provider: &SegmentedProvider,
    query: &[f32],
    rng: &mut Rng,
) -> u32 {
    let baseline = stream(provider, query, None);
    let mut floors: Vec<f32> = baseline
        .emitted
        .values()
        .map(|&bits| f32::from_bits(bits))
        .collect();
    floors.sort_by(f32::total_cmp);
    floors.dedup();
    let floors = &floors[floors.len().saturating_sub(4 * K)..];
    for schedule in 0..SCHEDULES {
        let run = stream(provider, query, Some((floors, rng)));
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
    baseline.summary.floor_pruned
}

#[test]
fn live_floors_filter_what_leaves_and_never_steer_the_walk() {
    let (provider, queries, dir) = segmented_shard("live-floor");
    let mut rng = Rng(0x2511);
    let mut pruned_walks = 0u32;
    for query in queries.as_chunks::<DIM>().0 {
        unary_live_floor_only_filters(&provider, query, &mut rng);
        pruned_walks += streams_reach_the_same_rows_under_any_schedule(&provider, query, &mut rng);
    }
    assert!(
        pruned_walks > 0,
        "no later segment pruned against the local floor, so nothing was tested"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}
