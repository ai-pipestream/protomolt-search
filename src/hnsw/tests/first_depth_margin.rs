//! A walk that paused at its first depth goes on under the bar the shards
//! proved, keeping a routing margin under it: the margin starts from the
//! rows the walk scored before it paused, and the walk prunes under the
//! margin, not at the bar itself.

use super::pausing::{first, go_on};
use super::settle::{one_sided, OneSided, DIM, ROWS};
use super::*;
use crate::vector::FloorPruneSpec;

const FIRST: usize = 20;
const DEEP: usize = 3_000;
/// The shards the bar of [`bar_of`] is proved over.
const SHARDS: usize = 16;

/// Options of a first beam of `FIRST` rows that goes on to `DEEP`, at floor
/// greediness `greediness_ppm`. As a node runs them, the first beam prunes
/// nothing and the walk going on prunes under the bar.
fn deepening(greediness_ppm: u32, prunes: bool) -> VectorSearchOptions<'static> {
    let spec = FloorPruneSpec {
        enabled: prunes,
        greediness_ppm,
        ..FloorPruneSpec::OFF
    };
    VectorSearchOptions {
        deepen_to: Some(DEEP),
        floor_prune: Some(spec),
        ..VectorSearchOptions::new().with_candidate_depth(FIRST)
    }
}

/// The bar a search of sixteen shards like this one proves: just under the
/// score of this shard's `DEEP / SHARDS`-th best row, the share of the best
/// `DEEP` it holds. Returns the bar and the best `DEEP` rows.
fn bar_of(vectors: &[f32], query: &[f32]) -> (f32, Vec<(u32, f32)>) {
    let best = exact_top_masked(vectors, DIM, query, &[true; ROWS], DEEP);
    let kth = best[DEEP / SHARDS - 1].1;
    (kth.next_down(), best)
}

/// Over every query, the rows at or over the bar the first beams found once
/// the paused ones went on under it, and the rows the walks scored going on,
/// at floor greediness `greediness_ppm`.
fn going_on_under_the_bar(greediness_ppm: u32) -> (usize, usize) {
    let OneSided {
        index,
        vectors,
        near,
        far,
    } = one_sided();
    let (options, pruning) = (
        deepening(greediness_ppm, false),
        deepening(greediness_ppm, true),
    );
    let (mut found, mut scored) = (0, 0);
    let queries = far.as_chunks::<DIM>().0.iter();
    for query in queries.chain(near.as_chunks::<DIM>().0) {
        let (bar, best) = bar_of(&vectors, query);
        let mut first = first(&index, query, options, f32::NEG_INFINITY);
        if let Some(walk) = first.paused.take() {
            scored += go_on(&index, query, pruning, (walk, bar), &mut first.sent).scored;
        }
        let sent = &first.sent;
        let over = best.iter().filter(|(_, score)| *score > bar);
        found += over
            .filter(|(row, _)| sent.contains_key(&i64::from(*row)))
            .count();
    }
    (found, scored)
}

/// A walk pruned at the bar itself (greediness 1) cuts off the rows it
/// would route through to reach the last of the answer's; the default
/// margin walks past them and finds at least as many of the best rows.
#[test]
fn a_walk_going_on_keeps_a_routing_margin_under_the_bar() {
    let (found, scored) = going_on_under_the_bar(0);
    let (found_at_bar, scored_at_bar) = going_on_under_the_bar(1_000_000);
    assert!(
        scored > scored_at_bar,
        "the margin scored {scored} rows, the bar alone {scored_at_bar}"
    );
    assert!(found >= found_at_bar, "{found} against {found_at_bar}");
}

/// The rows a walk scored before it paused are the first rows of its
/// margin, so it can prune from the moment it goes on: a margin that began
/// empty would prune nothing until the walk had scored as many rows again.
#[test]
fn a_walk_going_on_counts_the_rows_it_paused_on_into_its_margin() {
    let OneSided {
        index,
        vectors,
        far,
        ..
    } = one_sided();
    let options = deepening(0, false);
    let mut paused = 0;
    for query in far.as_chunks::<DIM>().0 {
        let (bar, _) = bar_of(&vectors, query);
        let Some(walk) = first(&index, query, options, f32::NEG_INFINITY).paused else {
            continue;
        };
        paused += 1;
        let (_, _, clamp) = index.going_on(&deepening(0, true), &walk, (bar, bar), DEEP);
        let clamp = clamp.expect("a walk going deeper keeps a margin");
        assert!(clamp.seen() > 0, "the margin starts empty");
    }
    assert!(paused > 0, "no first beam paused");
}
