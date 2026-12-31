//! Paused walks that can be kept no longer, many of them at the same moment:
//! each goes on alone to the answer of a shard that never waited, and the
//! room they took comes back.

use super::*;
use crate::pb::StreamSearchSummary;

const MANY: usize = 24;

/// What a scan did, without its timings.
fn work(summary: &StreamSearchSummary) -> (i32, u64, u64, u32, u32, u32) {
    let s = summary;
    let beam = (s.beam_doublings, s.widest_beam);
    (
        s.status,
        s.emitted,
        s.blocks_scanned,
        beam.0,
        beam.1,
        s.entry_restarts,
    )
}

fn held_bytes(node: &NodeServiceImpl) -> usize {
    node.paused_walks.held_bytes()
}

/// [`MANY`] streams of different queries pause on one set of segments.
/// Walks then pause on two newer sets, so the node keeps none of the first
/// any longer: every one of them goes on at that moment with all its walks,
/// finds the rows and does the work of the same query on a shard that
/// decides alone, and says so. None skips its wider walk. The bytes they
/// were counted with are free again, and so are the first set's images.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn walks_that_can_be_kept_no_longer_all_go_on_alone_at_once() {
    let (dir, node) = sealed_shard("outdated");
    let mut waiting = Vec::new();
    for seed in 0..400 {
        if waiting.len() == MANY {
            break;
        }
        let vector = on_side(1, -1.0, 0xA10_0000 + seed);
        let mut whole = Stream::open(&node, vector.clone(), None).await;
        let Outbound::Summary(alone) = whole.next().await else {
            panic!("a shard nobody offers to wait for settles alone");
        };
        if alone.beam_doublings == 0 {
            continue;
        }
        let mut stream = Stream::open(&node, vector, offer(true)).await;
        let Outbound::Unsettled(_) = stream.next().await else {
            panic!("a walk that widens alone pauses when it may: seed {seed}");
        };
        assert!(stream.rows.len() < whole.rows.len(), "rows come late");
        waiting.push((stream, whole.rows, alone));
    }
    assert_eq!(waiting.len(), MANY, "too few walks widen");
    let first = held_bytes(&node);
    assert!(first > 0);
    let mut past = vec![images(&node)];
    let mut later = Vec::new();
    for round in 0..2 {
        delete(&node, round).await;
        compact(&node).await;
        past.push(images(&node));
        later.push(Stream::waiting(&node).await);
    }
    for (at, (mut stream, mut rows, alone)) in waiting.into_iter().enumerate() {
        let Outbound::Summary(summary) = stream.next().await else {
            panic!("walk {at} goes on to its end");
        };
        assert!(summary.certified(), "{at}: {summary:?}");
        let widening = summary.widening.unwrap();
        let did = (widening.paused, widening.at_once, widening.went_on);
        assert_eq!((did, widening.skipped()), ((1, 1, 0), 0), "walk {at}");
        assert_eq!(work(&summary), work(&alone), "walk {at}");
        stream.rows.sort_unstable();
        rows.sort_unstable();
        assert_eq!(stream.rows, rows, "walk {at}");
    }
    // Each gave its room back before it said that it had ended. Only the
    // two that came later still wait, on the two newer sets.
    let left = held_bytes(&node);
    assert!(0 < left && left < first, "{left} of {first} bytes");
    held(&past, &[1, 2]).await;
    drop(later);
    // The shard itself still serves the newest.
    held(&past, &[2]).await;
    let until = std::time::Instant::now() + LIMIT;
    while held_bytes(&node) > 0 {
        assert!(std::time::Instant::now() < until, "walks are still counted");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
