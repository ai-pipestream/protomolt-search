//! A walk that pauses where its first beam ended goes on to exactly what it
//! would have found at once, or not at all when no late row matters.

use std::collections::BTreeMap;

use super::settle::{one_sided, OneSided, DIM, K, ROWS};
use super::*;
use crate::hnsw::stream::{PausedQuery, Resumed};
use crate::vector::VectorStreamSummary;

pub(super) type Sent = BTreeMap<i64, u32>;

/// Take a batch into `sent`; no row comes twice.
fn take(sent: &mut Sent, batch: &crate::vector::VectorStreamBatch<'_>) {
    for (&slot, score) in batch.slots.iter().zip(batch.scores) {
        assert!(sent.insert(slot, score.to_bits()).is_none(), "row {slot}");
    }
}

pub(super) fn at_once(
    index: &HnswIndex,
    query: &[f32],
    options: VectorSearchOptions<'_>,
) -> (Sent, VectorStreamSummary) {
    let mut sent = Sent::new();
    let summary = index
        .search_streaming_controlled(
            query,
            options,
            &mut |batch| {
                take(&mut sent, batch);
                VectorStreamControl::Continue
            },
            &mut || VectorStreamControl::Continue,
        )
        .unwrap();
    (sent, summary)
}

pub(super) struct First {
    pub(super) sent: Sent,
    summary: VectorStreamSummary,
    best: Vec<f32>,
    pub(super) paused: Option<PausedQuery>,
}

/// The first pass, under a live floor that rises to `floor` at once.
pub(super) fn first(
    index: &HnswIndex,
    query: &[f32],
    options: VectorSearchOptions<'_>,
    floor: f32,
) -> First {
    let mut sent = Sent::new();
    let (summary, best, paused) = index
        .stream_pausing(
            query,
            options,
            K,
            &mut |batch| {
                take(&mut sent, batch);
                VectorStreamControl::Continue
            },
            &mut || VectorStreamControl::RaiseFloor(floor),
        )
        .unwrap();
    First {
        sent,
        summary,
        best,
        paused,
    }
}

/// Go on from `paused` for `bar`, taking the new rows into `sent`.
pub(super) fn go_on(
    index: &HnswIndex,
    query: &[f32],
    options: VectorSearchOptions<'_>,
    (paused, bar): (PausedQuery, f32),
    sent: &mut Sent,
) -> Resumed {
    index
        .stream_go_on(
            query,
            options,
            paused,
            bar,
            &mut |batch| {
                take(sent, batch);
                VectorStreamControl::Continue
            },
            &mut || VectorStreamControl::Continue,
        )
        .unwrap()
}

/// Every query of both kinds, paused and gone on with, against the walk
/// that widens at once.
fn goes_on_to_the_same_rows(options: VectorSearchOptions<'_>) {
    let OneSided {
        index, near, far, ..
    } = one_sided();
    let mut paused = 0;
    for query in far
        .as_chunks::<DIM>()
        .0
        .iter()
        .chain(near.as_chunks::<DIM>().0)
    {
        let (whole, summary) = at_once(&index, query, options);
        let mut first = first(&index, query, options, f32::NEG_INFINITY);
        assert_eq!(first.summary.parts.beam_doublings, 0);
        let Some(walk) = first.paused else {
            assert_eq!(summary.parts.beam_doublings, 0);
            assert_eq!(first.sent, whole);
            assert_eq!(first.summary.units_scanned, summary.units_scanned);
            continue;
        };
        paused += 1;
        assert!(walk.bytes() > first.sent.len() * 8);
        let before = first.sent.len();
        let bar = (walk, f32::NEG_INFINITY);
        // Another search on this thread in between changes nothing.
        at_once(&index, &near[..DIM], options);
        let went = go_on(&index, query, options, bar, &mut first.sent);
        assert_eq!(first.sent, whole);
        assert_eq!(went.doublings, summary.parts.beam_doublings);
        assert_eq!(went.beam as u32, summary.parts.widest_beam);
        assert_eq!(went.emitted, first.sent.len() - before);
        assert_eq!(
            first.summary.units_scanned + went.scored,
            summary.units_scanned
        );
        assert!(!went.stopped);
    }
    assert!(paused >= 10, "{paused} walks paused");
}

#[test]
fn a_paused_walk_goes_on_to_the_rows_it_would_have_found_at_once() {
    goes_on_to_the_same_rows(VectorSearchOptions::new().with_candidate_depth(K));
}

#[test]
fn a_filtered_walk_pauses_and_goes_on_too() {
    let allow: Vec<bool> = (0..ROWS).map(|row| row % 4 != 1).collect();
    let mut options = VectorSearchOptions::new()
        .with_candidate_depth(K)
        .with_mask(&allow);
    options.filter_regime = Some(FilterRegime::Plain);
    goes_on_to_the_same_rows(options);
}

/// The best scores a walk reports are those of all it found, however few of
/// the rows a live floor let out.
#[test]
fn the_reported_scores_do_not_depend_on_the_live_floor() {
    let OneSided { index, far, .. } = one_sided();
    let options = VectorSearchOptions::new().with_candidate_depth(K);
    for query in far.as_chunks::<DIM>().0 {
        let open = first(&index, query, options, f32::NEG_INFINITY);
        let mut scores: Vec<f32> = open
            .sent
            .values()
            .map(|&bits| f32::from_bits(bits))
            .collect();
        scores.sort_unstable_by(|a, b| b.total_cmp(a));
        scores.truncate(K);
        assert_eq!(open.best, scores);
        let held = first(&index, query, options, scores[4]);
        assert!(held.sent.len() < open.sent.len());
        assert_eq!(held.best, scores);
        assert_eq!(held.paused.is_some(), open.paused.is_some());
    }
}

/// A walk goes on for a bar one of its late rows reaches, that row's own
/// score included, and not for a higher one.
#[test]
fn a_walk_goes_on_only_when_a_late_row_reaches_the_bar() {
    let OneSided { index, far, .. } = one_sided();
    let options = VectorSearchOptions::new().with_candidate_depth(K);
    let (mut went_on, mut ended) = (0, 0);
    for query in far.as_chunks::<DIM>().0 {
        let best = first(&index, query, options, f32::NEG_INFINITY).best;
        let mut goes = Vec::new();
        for bar in [1.5, best[0], best[K / 4], best[K - 1]] {
            let first = first(&index, query, options, f32::NEG_INFINITY);
            let Some(paused) = first.paused else {
                continue;
            };
            let mut sent = first.sent;
            let went = go_on(&index, query, options, (paused, bar), &mut sent);
            assert_eq!(went.doublings > 0, went.scored > 0);
            goes.push(went.doublings > 0);
        }
        // A lower bar never stops a walk a higher one lets go on.
        assert!(goes.is_sorted(), "{goes:?}");
        if let [above_all, .., at_the_last] = goes[..] {
            assert!(!above_all && at_the_last);
        }
        went_on += goes.iter().filter(|&&goes| goes).count();
        ended += goes.iter().filter(|&&goes| !goes).count();
    }
    assert!(went_on > 0 && ended > 0, "{went_on} and {ended}");
}

/// A walk that goes on for a bar sends no row under it: the caller holds
/// enough rows at or above the bar. Where it widens as far as the walk that
/// widens at once, it sends the same rows at or above the bar.
#[test]
fn a_walk_that_goes_on_sends_nothing_under_the_bar() {
    let OneSided { index, far, .. } = one_sided();
    let options = VectorSearchOptions::new().with_candidate_depth(K);
    let (mut went_on, mut compared) = (0, 0);
    for query in far.as_chunks::<DIM>().0 {
        let (whole, summary) = at_once(&index, query, options);
        let first = first(&index, query, options, f32::NEG_INFINITY);
        let bar = first.best[K - 1];
        let Some(paused) = first.paused else {
            continue;
        };
        let mut late = Sent::new();
        let went = go_on(&index, query, options, (paused, bar), &mut late);
        went_on += usize::from(went.doublings > 0);
        assert!(late.values().all(|&bits| f32::from_bits(bits) >= bar));
        let mut sent = first.sent;
        sent.extend(late);
        let above = |rows: &Sent| -> Sent {
            let rows = rows
                .iter()
                .filter(|&(_, &bits)| f32::from_bits(bits) >= bar);
            rows.map(|(&row, &bits)| (row, bits)).collect()
        };
        if went.doublings == summary.parts.beam_doublings {
            assert_eq!(above(&sent), above(&whole));
            compared += 1;
        }
    }
    assert!(went_on > 0 && compared > 0, "{went_on} and {compared}");
}

/// The live floor may have risen past the bar while the walk waited: it goes
/// on under that floor, and sends every row it finds from there.
#[test]
fn a_walk_that_goes_on_sends_nothing_under_the_live_floor() {
    let OneSided { index, far, .. } = one_sided();
    let options = VectorSearchOptions::new().with_candidate_depth(K);
    let mut compared = 0;
    for query in far.as_chunks::<DIM>().0 {
        let late = |live: Option<f32>| {
            let paused = first(&index, query, options, f32::NEG_INFINITY).paused?;
            let options = VectorSearchOptions {
                minimum_score: live,
                ..options
            };
            let mut late = Sent::new();
            let bar = f32::NEG_INFINITY;
            go_on(&index, query, options, (paused, bar), &mut late);
            Some(late)
        };
        let Some(all) = late(None) else {
            continue;
        };
        let floor = nth_best(&all, all.len() / 2).expect("late rows");
        let sent = late(Some(floor)).expect("the walk pauses every time");
        assert_eq!(sent, from(&all, floor));
        compared += usize::from(sent.len() < all.len());
    }
    assert!(compared > 0);
}

/// The rows of `sent` that score at least `bar`.
fn from(sent: &Sent, bar: f32) -> Sent {
    let rows = sent
        .iter()
        .filter(|&(_, &bits)| f32::from_bits(bits) >= bar);
    rows.map(|(&row, &bits)| (row, bits)).collect()
}

/// The `at`-th best score of `sent`, if it has that many rows.
fn nth_best(sent: &Sent, at: usize) -> Option<f32> {
    let mut scores: Vec<f32> = sent.values().map(|&bits| f32::from_bits(bits)).collect();
    scores.sort_unstable_by(|a, b| b.total_cmp(a));
    scores.get(at).copied()
}

/// A late row that scores just the bar is sent: it may be the answer's last
/// row, or share its score.
#[test]
fn a_walk_that_goes_on_sends_a_row_at_the_bar() {
    let OneSided { index, far, .. } = one_sided();
    let options = VectorSearchOptions::new().with_candidate_depth(K);
    let mut compared = 0;
    for query in far.as_chunks::<DIM>().0 {
        let late = |bar: f32| {
            let paused = first(&index, query, options, f32::NEG_INFINITY).paused?;
            let mut late = Sent::new();
            let went = go_on(&index, query, options, (paused, bar), &mut late);
            Some((late, went.doublings))
        };
        let Some((all, doublings)) = late(f32::NEG_INFINITY) else {
            continue;
        };
        for bar in [0, K / 4, K]
            .into_iter()
            .filter_map(|at| nth_best(&all, at))
        {
            let (sent, went) = late(bar).expect("the walk pauses every time");
            if went == doublings {
                assert_eq!(sent, from(&all, bar));
                compared += 1;
            }
        }
    }
    assert!(compared > 0);
}

/// A walk that goes on for a reader that keeps only so many rows sends that
/// many of the best it finds from there, and few under those.
#[test]
fn a_walk_that_goes_on_sends_few_rows_its_reader_cannot_keep() {
    let OneSided { index, far, .. } = one_sided();
    let open = VectorSearchOptions::new().with_candidate_depth(K);
    let late = |query: &[f32], options| {
        let paused = first(&index, query, options, f32::NEG_INFINITY).paused?;
        let mut late = Sent::new();
        let all = f32::NEG_INFINITY;
        go_on(&index, query, options, (paused, all), &mut late);
        Some(late)
    };
    for top in [2, K] {
        let (mut all_sent, mut kept_sent) = (0, 0);
        for query in far.as_chunks::<DIM>().0 {
            let Some(all) = late(query, open) else {
                continue;
            };
            let kept = late(query, open.with_top_rows(top)).expect("the same walk");
            let last = nth_best(&all, top - 1).expect("many late rows");
            assert_eq!(from(&kept, last), from(&all, last));
            all_sent += all.len();
            kept_sent += kept.len();
        }
        assert!(4 * kept_sent < all_sent, "{kept_sent} of {all_sent}");
    }
}

#[test]
fn a_walk_that_may_not_pause_is_refused() {
    let OneSided { index, far, .. } = one_sided();
    let options = VectorSearchOptions::new().with_candidate_depth(K);
    let refuse = |query: &[f32], options| {
        let sink = &mut |_: &crate::vector::VectorStreamBatch<'_>| VectorStreamControl::Continue;
        let control = &mut || VectorStreamControl::Continue;
        index.stream_pausing(query, options, K, sink, control).err()
    };
    let mut hops = options;
    hops.opportunistic_hops = Some(4);
    assert!(refuse(&far[..DIM], hops).is_some());
    assert!(refuse(&far[..2 * DIM], options).is_some());
    assert!(refuse(&far[..DIM], options).is_none());
}
