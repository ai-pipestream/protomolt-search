//! A first beam asked to go deeper once told ends with what a search of the
//! whole depth finds: it pauses and goes on, or it searches that depth at
//! once where it could not have paused on the way. A first beam that ended
//! at its own depth would send a fraction of the rows.

use super::pausing::{at_once, first, go_on, Sent};
use super::settle::{one_sided, OneSided, DIM, ROWS};
use super::*;
use crate::vector::{PatienceSpec, PatienceWindow};

/// The first depth, far under the whole: four doublings of its beam stay
/// under the whole depth's beam.
const FIRST: usize = 20;
const DEEP: usize = 3_000;

/// Every query of both kinds under `options`, whose mask is `allow`, first
/// beam and all, against the search of the whole depth: both are scored
/// on the best `deep` allowed rows, and the first beam may find at most one
/// in a hundred fewer. Returns how many first beams paused.
fn ends_as_deep_as(options: VectorSearchOptions<'_>, allow: &[bool], deep: usize) -> usize {
    let OneSided {
        index,
        vectors,
        near,
        far,
    } = one_sided();
    let deepening = VectorSearchOptions {
        deepen_to: Some(deep),
        ..options.with_candidate_depth(FIRST)
    };
    let (mut paused, mut found, mut whole_found) = (0, 0, 0);
    let queries = far
        .as_chunks::<DIM>()
        .0
        .iter()
        .chain(near.as_chunks::<DIM>().0);
    for query in queries {
        let best = exact_top_masked(&vectors, DIM, query, allow, deep);
        let kept = |sent: &Sent| {
            let rows = best
                .iter()
                .filter(|(row, _)| sent.contains_key(&i64::from(*row)));
            rows.count()
        };
        let (whole, _) = at_once(&index, query, options.with_candidate_depth(deep));
        let mut first = first(&index, query, deepening, f32::NEG_INFINITY);
        if let Some(walk) = first.paused.take() {
            paused += 1;
            let bar = (walk, f32::NEG_INFINITY);
            go_on(&index, query, deepening, bar, &mut first.sent);
        }
        found += kept(&first.sent);
        whole_found += kept(&whole);
    }
    assert!(
        found * 100 >= whole_found * 99,
        "{found} against {whole_found}"
    );
    paused
}

/// [`ends_as_deep_as`] with no mask, to `DEEP`.
fn ends_as_deep_as_asked(options: VectorSearchOptions<'_>) -> usize {
    ends_as_deep_as(options, &[true; ROWS], DEEP)
}

#[test]
fn a_first_beam_goes_as_deep_as_asked() {
    let paused = ends_as_deep_as_asked(VectorSearchOptions::new());
    assert!(paused > 0);
}

/// A first beam that doubled past the whole depth's beam is settled for the
/// first depth's rows only; it pauses and goes on to settle for the whole
/// depth's.
#[test]
fn a_first_beam_wider_than_the_whole_depth_still_goes_on() {
    let paused = ends_as_deep_as(VectorSearchOptions::new(), &[true; ROWS], 400);
    assert!(paused > 0);
}

#[test]
fn a_first_beam_with_patience_searches_the_whole_depth_at_once() {
    let patience = PatienceSpec {
        saturation: 0.95,
        saturation_ppm: Some(950_000),
        patience: 2,
        ascent_gate: 0,
        window: PatienceWindow::Beam,
    };
    let paused = ends_as_deep_as_asked(VectorSearchOptions::new().with_patience(patience));
    assert_eq!(paused, 0);
}

#[test]
fn a_first_beam_over_an_enumerated_mask_searches_the_whole_depth_at_once() {
    let allow: Vec<bool> = (0..ROWS).map(|row| row % 2 == 0).collect();
    let mut options = VectorSearchOptions::new().with_mask(&allow);
    options.enumerate_max_rows = Some(ROWS);
    assert_eq!(ends_as_deep_as(options, &allow, DEEP), 0);
}

#[test]
fn a_first_beam_walking_through_a_mask_searches_the_whole_depth_at_once() {
    let allow: Vec<bool> = (0..ROWS).map(|row| row % 3 == 0).collect();
    let mut options = VectorSearchOptions::new().with_mask(&allow);
    options.filter_regime = Some(FilterRegime::FilterAware);
    assert_eq!(ends_as_deep_as(options, &allow, DEEP), 0);
}

/// Deleted rows not yet compacted away leave a mask of nearly every row:
/// the far probe routes it plain, and the first beam pauses. The whole
/// depth is one at which the mask is walked, not enumerated.
#[test]
fn a_first_beam_over_a_few_deleted_rows_pauses() {
    for every in [1_000, 20] {
        let allow: Vec<bool> = (0..ROWS).map(|row| row % every != 0).collect();
        let options = VectorSearchOptions::new().with_mask(&allow);
        let paused = ends_as_deep_as(options, &allow, 300);
        assert!(paused > 0, "one row in {every} deleted");
    }
}

/// A sparse mask the far probe routes to a walk through it: that walk
/// searches the whole width at once.
#[test]
fn a_first_beam_routed_through_a_sparse_mask_searches_the_whole_depth_at_once() {
    let allow: Vec<bool> = (0..ROWS).map(|row| row % 10 == 0).collect();
    let mut options = VectorSearchOptions::new().with_mask(&allow);
    options.enumerate_max_rows = Some(0);
    assert_eq!(ends_as_deep_as(options, &allow, DEEP), 0);
}

/// A mask of half the rows of a sparse graph: at the first depth a walk is
/// cheaper than enumerating it, at the whole depth enumerating is. The first
/// beam answers as the whole depth does, by enumerating.
#[test]
fn a_mask_enumerated_at_the_whole_depth_is_enumerated_by_the_first_beam() {
    const ROWS_HALVED: usize = 20_000;
    let (vectors, queries) = corpus_with_queries(ROWS_HALVED, 8, DIM, 0x0F12_57D2);
    let mut index = HnswIndex::new(
        DIM,
        HnswConfig {
            m: 8,
            ef_construction: 40,
            ..config(BuildMode::FixedOrder)
        },
    )
    .unwrap();
    index.add(&vectors, DIM).unwrap();
    index.prepare().unwrap();
    let allow: Vec<bool> = (0..ROWS_HALVED).map(|row| row % 2 == 0).collect();
    let options = VectorSearchOptions::new().with_mask(&allow);
    let deepening = VectorSearchOptions {
        deepen_to: Some(1_000),
        ..options.with_candidate_depth(470)
    };
    for (at, query) in queries.as_chunks::<DIM>().0.iter().enumerate() {
        let (whole, _) = at_once(&index, query, options.with_candidate_depth(1_000));
        let first = first(&index, query, deepening, f32::NEG_INFINITY);
        assert!(first.paused.is_none(), "query {at}");
        assert_eq!(first.sent, whole, "query {at}");
    }
}
