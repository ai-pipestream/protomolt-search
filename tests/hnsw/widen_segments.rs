//! Paused walks over a shard of several sealed segments.

use super::*;

/// A shard whose rows lie in four sealed segments, each with a graph of its
/// own, and a tail.
async fn shard_of_segments(tag: &str) -> Shard {
    let dir = tempdir(&format!("widen_{tag}"));
    let node = NodeServiceImpl::open(config(&dir, 0), None).unwrap();
    let faults = Faults::default();
    let (addr, _) = serve_faulty(node, faults.clone()).await;
    configure_as(&addr, &fixtures::fixed_graph_index()).await;
    for part in 0..4 {
        let ids: Vec<usize> = (part * 3_000..(part + 1) * 3_000).collect();
        append_identified(
            &addr,
            &ids,
            1,
            on_side(3_000, 1.0, 0x71DE_0000 + part as u64),
        )
        .await;
        flush(&addr).await;
    }
    delete(&addr, (0..12_000).step_by(601).collect()).await;
    let ids: Vec<usize> = (12_000..12_050).collect();
    append_identified(&addr, &ids, 1, on_side(50, 1.0, 0x71DE_0200)).await;
    Shard { dir, addr, faults }
}

/// Every segment whose walk paused goes on, not only the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_scan_goes_on_in_every_segment() {
    let shard = shard_of_segments("segments").await;
    let mut went_on = 0;
    for q in 0..12 {
        let (rows, whole) = alone(&shard.addr, q).await;
        let mut talk = Talk::open(&shard.addr, start(q, offer(60_000))).await;
        let summary = match talk.next().await.unwrap() {
            Said::Unsettled(_) => {
                went_on += 1;
                talk.bar(None).await;
                talk.summary().await
            }
            Said::Summary(summary) => summary,
            other => panic!("{other:?}"),
        };
        assert_eq!((&talk.rows, work(&summary)), (&rows, work(&whole)), "q{q}");
    }
    assert!(went_on > 0);
}

/// The first depth each segment's first beam looks: a fifth of [`K`].
const FIRST: u32 = K / 5;

/// A pruning start whose walks pause at [`FIRST`] and wait `max_wait_ms`
/// for the bar, as a coordinator asks a shard that measures the cap from
/// the first beams.
fn first_beams(q: u64, max_wait_ms: u32) -> StartStreamSearch {
    let offer = StreamWidenOffer {
        max_wait_ms,
        best_scores: 0,
        rows_before_bar: true,
        first_depth: Some(FIRST),
    };
    StartStreamSearch {
        floor_prune: Some(true),
        floor_k: Some(K),
        ..start(q, Some(offer))
    }
}

/// Just under the score of the `K`-th best of `rows`, when there are as
/// many: the cap the rows prove.
fn cap_of(rows: &BTreeMap<u64, u32>) -> Option<f32> {
    let mut scores: Vec<f32> = rows.values().map(|bits| f32::from_bits(*bits)).collect();
    scores.sort_unstable_by(|a, b| b.total_cmp(a));
    scores.get(K as usize - 1).map(|kth| kth.next_down())
}

/// First beams over a shard of several segments pause, and go on under the
/// cap to the rows a whole walk finds over it, also when the shard is
/// compacted while they wait: the walks go on over the rows they paused on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_beams_go_on_in_every_segment_and_over_a_compaction() {
    for compact in [false, true] {
        let shard = shard_of_segments(&format!("first_beams_{compact}")).await;
        let mut paused = 0;
        for q in 0..8 {
            let (whole, _) = alone(&shard.addr, q).await;
            // The walk waits for the bar however long the compaction takes.
            let mut talk = Talk::open(&shard.addr, first_beams(q, u32::MAX)).await;
            match talk.next().await.unwrap() {
                Said::Unsettled(_) => {
                    paused += 1;
                    if compact && paused == 1 {
                        let client = NodeServiceClient::connect(shard.addr.clone()).await;
                        let request = CompactShardRequest::default();
                        let done = client.unwrap().compact_shard(request).await.unwrap();
                        assert!(done.into_inner().tombstones_reclaimed > 0);
                        talk.still_paused("compaction").await;
                    }
                    talk.bar(cap_of(&talk.rows)).await;
                    talk.summary().await;
                }
                Said::Summary(_) => {}
                other => panic!("{other:?}"),
            }
            let cap = cap_of(&talk.rows).unwrap_or(f32::NEG_INFINITY);
            let over = |rows: &BTreeMap<u64, u32>| -> Vec<u64> {
                let scored = rows.iter().filter(|(_, bits)| f32::from_bits(**bits) > cap);
                scored.map(|(id, _)| *id).collect()
            };
            let (found, want) = (over(&talk.rows), over(&whole));
            let missed = want.iter().filter(|id| !found.contains(id)).count();
            assert!(
                missed * 50 <= want.len(),
                "compact={compact} q{q}: {missed} of {}",
                want.len()
            );
            // A compacted shard numbers its rows anew, so the ids a later
            // walk sends are no longer the documents' numbers.
            if compact && paused > 0 {
                break;
            }
        }
        assert!(paused > 0, "compact={compact}: no first beam paused");
    }
}

/// A first beam whose wait for the bar ends goes on alone to the depth
/// asked, unpruned: its rows so far are a first beam, not an answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_beam_whose_wait_ends_goes_on_alone() {
    let shard = shard_of_segments("first_beam_wait_ends").await;
    let mut paused = 0;
    for q in 0..8 {
        let (whole, _) = alone(&shard.addr, q).await;
        let mut talk = Talk::open(&shard.addr, first_beams(q, 20)).await;
        let summary = match talk.next().await.unwrap() {
            Said::Unsettled(_) => {
                paused += 1;
                talk.summary().await
            }
            Said::Summary(summary) => summary,
            other => panic!("{other:?}"),
        };
        let widening = summary.widening.unwrap_or_default();
        assert_eq!(widening.skipped(), 0, "q{q}: {widening:?}");
        // The best `K` rows of the walk to the whole depth are found.
        let cap = cap_of(&whole).unwrap_or(f32::NEG_INFINITY);
        let best = whole
            .iter()
            .filter(|(_, bits)| f32::from_bits(**bits) > cap);
        let (missed, of) = best.fold((0, 0), |(missed, of), (id, _)| {
            (missed + usize::from(!talk.rows.contains_key(id)), of + 1)
        });
        assert!(missed * 50 <= of, "q{q}: {missed} of {of}");
    }
    assert!(paused > 0, "no first beam paused");
}
