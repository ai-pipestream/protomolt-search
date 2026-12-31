//! A walk that still finds many of its best rows late widens its beam and
//! goes on; one that has settled, or that something else ended, does not.

use super::live_floor::stream;
use super::*;
use crate::vector::{FloorPruneSpec, PatienceSpec, PatienceWindow};

pub(super) const DIM: usize = 32;
pub(super) const ROWS: usize = 12_000;
pub(super) const K: usize = 100;
/// `K` and the spare of `ROWS` rows.
const BEAM: u32 = 143;

/// Rows on one side of the space, queries among them, and queries that lie
/// at a right angle to that side: their best rows are far from each other.
pub(super) struct OneSided {
    pub(super) index: HnswIndex,
    pub(super) vectors: Vec<f32>,
    pub(super) near: Vec<f32>,
    pub(super) far: Vec<f32>,
}

pub(super) fn one_sided() -> OneSided {
    let mut rng = Rng(0x005E_771E);
    let mut draw = |count: usize, side: f32| {
        let mut out = Vec::with_capacity(count * DIM);
        for _ in 0..count {
            let mut row: Vec<f32> = (0..DIM).map(|_| rng.normal()).collect();
            row[0] = side;
            let norm = row.iter().map(|x| x * x).sum::<f32>().sqrt();
            out.extend(row.iter().map(|x| x / norm));
        }
        out
    };
    let vectors = draw(ROWS, 9.0);
    let near = draw(20, 9.0);
    let far = draw(20, -9.0);
    OneSided {
        index: built(&vectors, DIM, BuildMode::FixedOrder),
        vectors,
        near,
        far,
    }
}

fn found(vectors: &[f32], query: &[f32], slots: &[i64]) -> usize {
    let best = exact_top(vectors, DIM, query, K);
    let kept = best.iter().filter(|&&row| slots.contains(&i64::from(row)));
    kept.count()
}

#[test]
fn a_query_unlike_the_rows_widens_its_beam_and_finds_more() {
    let OneSided {
        index,
        vectors,
        near,
        far,
    } = one_sided();
    let options = VectorSearchOptions::new().with_candidate_depth(K);
    let (mut fixed, mut widened, mut doublings) = (0, 0, 0);
    for query in far.as_chunks::<DIM>().0 {
        let (hits, answer) = index
            .search_with_stats(query, K, BEAM as usize, options)
            .unwrap();
        assert_eq!(answer.stats.doublings, 0, "a named beam stays as it is");
        let narrow: Vec<i64> = hits.iter().map(|hit| i64::from(hit.0)).collect();
        fixed += found(&vectors, query, &narrow);

        let results = index.search(query, K, options).unwrap();
        widened += found(&vectors, query, results.slots_for_query(0));
        let parts = results.parts;
        assert!(parts.beam_doublings <= 4);
        assert_eq!(parts.widest_beam, BEAM << parts.beam_doublings);
        doublings += parts.beam_doublings;
        let mut named = options;
        named.beam = Some(K);
        let fixed_parts = index.search(query, K, named).unwrap().parts;
        assert_eq!(
            (fixed_parts.beam_doublings, fixed_parts.widest_beam),
            (0, BEAM)
        );

        let streamed = stream(&index, query, options.with_top_rows(K), None);
        assert_eq!(streamed.summary.parts, parts);
        for slot in results.slots_for_query(0) {
            assert!(streamed.emitted.contains_key(slot), "row {slot}");
        }
    }
    assert!(doublings >= 20, "{doublings} doublings over 20 queries");
    assert!(
        widened >= fixed + 20 * K / 20,
        "{widened} against {fixed} of {}",
        20 * K
    );

    for query in near.as_chunks::<DIM>().0 {
        let results = index.search(query, K, options).unwrap();
        if results.parts.beam_doublings == 0 {
            let (hits, _) = index
                .search_with_stats(query, K, BEAM as usize, options)
                .unwrap();
            let rows: Vec<i64> = hits.iter().map(|hit| i64::from(hit.0)).collect();
            assert_eq!(rows, results.slots_for_query(0));
        }
    }
}

/// The rows a widened walk returns are those of a walk that had the beam
/// from the start, for no more rows scored.
#[test]
fn a_widened_walk_ends_where_a_wide_one_does() {
    let OneSided { index, far, .. } = one_sided();
    let options = VectorSearchOptions::new().with_candidate_depth(K);
    for query in far.as_chunks::<DIM>().0 {
        let streamed = stream(&index, query, options, None);
        let wide = streamed.summary.parts.widest_beam as usize;
        let results = index.search(query, K, options).unwrap();
        let (hits, answer) = index.search_with_stats(query, K, wide, options).unwrap();
        let rows: Vec<i64> = hits.iter().map(|hit| i64::from(hit.0)).collect();
        assert_eq!(rows, results.slots_for_query(0));
        assert_eq!(streamed.summary.units_scanned as u64, answer.stats.scored);
    }
}

#[test]
fn a_filtered_walk_widens_through_the_rows_it_may_not_return() {
    let OneSided {
        index,
        vectors,
        far,
        ..
    } = one_sided();
    let allow: Vec<bool> = (0..ROWS).map(|row| row % 4 != 1).collect();
    let mut options = VectorSearchOptions::new()
        .with_candidate_depth(K)
        .with_mask(&allow);
    options.filter_regime = Some(FilterRegime::Plain);
    let (mut fixed, mut widened, mut doublings) = (0, 0, 0);
    for query in far.as_chunks::<DIM>().0 {
        let truth = exact_top_masked(&vectors, DIM, query, &allow, K);
        let right = |slots: &[i64]| {
            let kept = truth.iter().filter(|hit| slots.contains(&i64::from(hit.0)));
            kept.count()
        };
        let results = index.search(query, K, options).unwrap();
        let slots = results.slots_for_query(0);
        assert!(slots.iter().all(|&slot| allow[slot as usize]));
        widened += right(slots);
        doublings += results.parts.beam_doublings;
        let (hits, _) = index
            .search_with_stats(query, K, BEAM as usize, options)
            .unwrap();
        let narrow: Vec<i64> = hits.iter().map(|hit| i64::from(hit.0)).collect();
        fixed += right(&narrow);
    }
    assert!(doublings >= 20, "{doublings} doublings over 20 queries");
    assert!(widened > fixed, "{widened} against {fixed}");
}

/// Patience and the floor end a walk on purpose, so it stays ended.
#[test]
fn a_walk_that_was_ended_early_does_not_widen() {
    let OneSided {
        index,
        vectors,
        far,
        ..
    } = one_sided();
    let patience = PatienceSpec {
        saturation: 0.95,
        saturation_ppm: None,
        patience: 8,
        window: PatienceWindow::Beam,
        ascent_gate: 0,
    };
    let prune = FloorPruneSpec {
        enabled: true,
        floor_k: K,
        share_ppm: 1_000_000,
        greediness_ppm: 1_000_000,
        clamp_min: 1,
    };
    for query in far.as_chunks::<DIM>().0 {
        let options = VectorSearchOptions::new().with_candidate_depth(K);
        let patient = index.search(query, K, options.with_patience(patience));
        assert_eq!(patient.unwrap().parts.beam_doublings, 0);

        let last = exact_top(&vectors, DIM, query, K)[K - 1] as usize;
        let floor = crate::exact_vectors::dot(&vectors[last * DIM..][..DIM], query);
        let pruned = options.with_floor_prune(prune).with_prune_floor(floor);
        let results = index.search(query, K, pruned).unwrap();
        assert_eq!(results.floor_pruned, 1);
        assert_eq!(results.parts.beam_doublings, 0);
    }
}
