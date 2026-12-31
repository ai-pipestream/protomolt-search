//! Paused walks the node can keep no longer, on real nodes: walks have
//! paused on two newer sets of segments. The scan goes on alone when its
//! caller takes the rows, through a relay too, and a whole search counts it
//! and warns of nothing. So do searches of a fleet without room for a paused
//! walk.

use super::*;
use crate::fixtures::dense_request;
use pipestream_search::pb::DenseExecutionMode;

/// How many rows [`newer_set`] adds.
const MORE: usize = 20;

/// Seal [`MORE`] new rows of shard `addr` in a segment of their own, and
/// pause a walk on the set of segments that makes. `from` is the shard's
/// next free row: a row's document is named after its number. The walk stays
/// paused while what comes back is kept.
async fn newer_set(addr: &str, from: usize) -> Talk {
    let ids: Vec<usize> = (from..from + MORE).collect();
    let rows = on_side(MORE, 1.0, 0x71DE_0300 + from as u64);
    append_identified(addr, &ids, 1, rows).await;
    flush(addr).await;
    let q = widening_query(addr, 0).await;
    let mut talk = Talk::open(addr, start(q, offer(60_000))).await;
    talk.paused().await;
    talk
}

/// What became of a scan's paused walks: paused, widened at once, went on
/// when told, skipped.
fn became(summary: &StreamSearchSummary) -> (u32, u32, u32, u32) {
    let it = summary.widening.unwrap();
    (it.paused, it.at_once, it.went_on, it.skipped())
}

/// For a caller that takes rows before it has told a bar, the scan goes on
/// with every walk to the rows and the work of a shard that decides alone,
/// over the rows it began with. For one that does not, its first answer
/// stands and says that its wider walk was skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_the_node_can_keep_no_longer_goes_on_alone_when_its_caller_takes_the_rows() {
    for takes_rows in [true, false] {
        let shard = shard(&format!("outdated_{takes_rows}"), 0, None).await;
        let addr = &shard.addr;
        let q = widening_query(addr, 0).await;
        let (rows, whole) = alone(addr, q).await;
        let asks = StreamWidenOffer {
            rows_before_bar: takes_rows,
            ..offer(60_000).unwrap()
        };
        let mut first = Talk::open(addr, start(q, Some(asks))).await;
        let paused = first.paused().await;
        let early = first.rows.clone();
        assert!(early.len() < rows.len(), "rows come late");
        let one = newer_set(addr, ROWS).await;
        first.still_paused("first newer set").await;
        let two = newer_set(addr, ROWS + MORE).await;
        let summary = first.summary().await;
        assert!(summary.certified(), "{summary:?}");
        if takes_rows {
            assert_eq!((&first.rows, work(&summary)), (&rows, work(&whole)));
            assert_eq!(became(&summary), (1, 1, 0, 0));
        } else {
            assert_eq!((&first.rows, work(&summary)), (&early, work(&paused)));
            assert_eq!(became(&summary), (1, 0, 0, 1));
            assert_eq!(summary.widening.unwrap().skipped_wait_ended, 1);
        }
        drop((one, two));
    }
}

/// A relay passes on the rows of a child that went on alone, though its
/// parent has told no bar, and its own answer ends with the child's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_passes_on_the_rows_of_a_child_that_goes_on_alone() {
    let shard = shard("outdated_relay", 0, None).await;
    let addr = &shard.addr;
    let q = widening_query(addr, 0).await;
    let (rows, _) = alone(addr, q).await;
    let relay = relay(vec![addr.clone()]).await;
    let mut talk = Talk::open(&relay, start(q, offer(60_000))).await;
    talk.paused().await;
    assert!(talk.rows.len() < rows.len(), "rows come late");
    let one = newer_set(addr, ROWS).await;
    let two = newer_set(addr, ROWS + MORE).await;
    let summary = tokio::time::timeout(Duration::from_secs(60), talk.summary())
        .await
        .expect("the relay ends when its only child has, without a bar");
    assert!(summary.certified(), "{summary:?}");
    assert_eq!(talk.rows, rows);
    assert_eq!(summary.emitted, rows.len() as u64);
    assert_eq!(became(&summary), (1, 1, 0, 0));
    assert_eq!(summary.coverage.unwrap().shards_complete, 1);
    drop((one, two));
}

/// A whole search while the other shard is slow to start: the first shard
/// pauses, can be kept no longer, and goes on alone. The answer has every
/// row that shard finds alone and that scores above its last one. It is a
/// success without an issue, skipped nothing, and counts the shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_counts_a_shard_that_went_on_alone_and_warns_of_nothing() {
    let first = shard("outdated_search", 0, None).await;
    let other = shard("outdated_search", 1, None).await;
    let addrs = vec![first.addr.clone(), other.addr.clone()];
    let coordinator = identified_coordinator(addrs).with_stream_search(true);
    let mut from = ROWS;
    let mut went_alone = false;
    // The first walk of a shard takes milliseconds. A round in which it has
    // not paused before the writes shows nothing, and the next waits longer.
    for wait_ms in [200, 2_000, 10_000] {
        let q = widening_query(&first.addr, 0).await;
        let (rows, _) = alone(&first.addr, q).await;
        other.faults.hold("StreamSearch");
        let calls = first.faults.calls("StreamSearch");
        let writes = async {
            first.faults.wait_for_calls("StreamSearch", calls + 1).await;
            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            let one = newer_set(&first.addr, from).await;
            let two = newer_set(&first.addr, from + MORE).await;
            other.faults.heal();
            (one, two)
        };
        let (got, later) = tokio::join!(search(&coordinator, ask(q, K)), writes);
        drop(later);
        from += 2 * MORE;
        assert_eq!(got.status, QueryStatus::Success as i32, "{:?}", got.issues);
        assert!(got.issues.is_empty(), "{:?}", got.issues);
        assert_eq!(got.widenings_skipped, 0);
        assert_eq!(got.hits.len(), K as usize);
        if got.widenings_at_once == 0 {
            continue;
        }
        assert_eq!(got.widenings_at_once, 1);
        let last = got.hits.last().unwrap().score;
        let found: Vec<u64> = got.hits.iter().map(|hit| hit.vector_id).collect();
        for (id, score) in &rows {
            let score = f32::from_bits(*score);
            assert!(score <= last || found.contains(id), "row {id} at {score}");
        }
        println!("the shard went on alone after a wait of {wait_ms} ms");
        went_alone = true;
        break;
    }
    assert!(went_alone, "the shard never paused before the writes");
}

/// Nodes without room for a paused walk: a shard whose walk has not settled
/// widens at once, on what it knows alone. A `Search` and a `Query` both
/// count those shards. None skipped anything, so neither warns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_and_a_query_count_the_shards_that_widened_at_once() {
    let mut shards = Vec::new();
    for at in 0..2 {
        shards.push(shard("no_room", at, Some(1)).await);
    }
    let addrs = shards.iter().map(|it| it.addr.clone()).collect();
    let coordinator = identified_coordinator(addrs).with_stream_search(true);
    let mut counted = [0, 0];
    for q in 0..12 {
        let got = search(&coordinator, ask(q, K)).await;
        assert_eq!(got.status, QueryStatus::Success as i32, "{:?}", got.issues);
        assert_eq!(got.widenings_skipped, 0, "q{q}");
        assert!(got.widenings_at_once <= 2, "q{q}");
        if got.beam_doublings > 0 {
            assert!(got.widenings_at_once > 0, "q{q}: nobody kept the walk");
        }
        counted[0] += got.widenings_at_once;

        let request = dense_request(&far_query(q), K, DenseExecutionMode::Balanced);
        let answer = coordinator.query(Request::new(request)).await;
        let answer = answer.unwrap().into_inner();
        assert_eq!(answer.status, QueryStatus::Success as i32, "q{q}");
        let execution = answer.dense_execution.unwrap();
        assert_eq!(execution.widenings_skipped, 0, "q{q}");
        assert!(execution.widenings_at_once <= 2, "q{q}");
        if execution.beam_doublings > 0 {
            assert!(execution.widenings_at_once > 0, "q{q}");
        }
        counted[1] += execution.widenings_at_once;
    }
    assert!(counted[0] > 0 && counted[1] > 0, "{counted:?}");
}
