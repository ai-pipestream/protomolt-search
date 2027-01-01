//! A copy whose round was cut off says how far it has got, and is compared by that.

use std::path::{Path, PathBuf};

use super::further::FurtherPlace;
use super::health_here;
use super::{Filled, HeldAtCursor, OwnLog};
use crate::node_agent::closed_tests::over;
use crate::node_agent::host::node_health;
use crate::node_agent::lead_tests::started_again;
use crate::node_agent::moves_tests::{lose, Move};
use crate::node_agent::rows_past_cursor_tests::three_copies;
use crate::node_agent::split::retry_tests::{add_documents_of, add_rows, add_vectors_of, ROWS};
use crate::node_agent::{NodeAgent, PlacedShard};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    DeleteDocumentsRequest, HealthResponse, LogEnd, LogOrigin, LogPosition, ShardReplicaState,
};
use crate::replication::cut_off_round_tests::gets_only;
use crate::wal::EarlierLog;

async fn a_row(it: &Move, key: &str) {
    add_rows(&it.old_addr, &[key.into()]).await.unwrap();
}

async fn a_delete(it: &Move) {
    let client = NodeServiceClient::connect(it.old_addr.clone()).await;
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![3],
        ..Default::default()
    };
    client.unwrap().delete_documents(delete).await.unwrap();
}

/// The last record of the log of `a`.
async fn end_of_a(it: &Move) -> u64 {
    let health = node_health(&it.old_addr, Default::default()).await;
    health.unwrap().wal_high_watermark
}

async fn held_by(node: &NodeAgent) -> HealthResponse {
    let shard = node.served("s0").unwrap();
    health_here("s0", &shard.node).await.unwrap()
}

/// A round of `node` that is cut off once it has brought `calls` writes.
pub(in crate::node_agent) async fn round_of(calls: usize, it: &Move, node: &NodeAgent) {
    let (own, service) = {
        let shards = node.shards();
        (shards["s0"].addr.clone(), shards["s0"].node.clone())
    };
    let (addr, link) = gets_only(calls, &service).await;
    let goes_to = |addr: &str| node.shards().get_mut("s0").unwrap().addr = addr.to_string();
    goes_to(&addr);
    let primary = reported(it, "a").await;
    let round = node.catch_up("s0", &primary, 1, None).await;
    assert!(round.is_err_and(|error| error.contains("the primary is lost")));
    goes_to(&own);
    link.abort();
}

async fn reported(it: &Move, node_id: &str) -> ShardReplicaState {
    let copies = it.plan().await.replicas;
    let mut copies = copies.into_iter();
    copies.find(|copy| copy.node_id == node_id).unwrap()
}

async fn stated(it: &Move, node: &NodeAgent) -> LogPosition {
    node.report_all().await.unwrap();
    let copy = reported(it, node.node_id()).await;
    copy.log_position.unwrap()
}

/// A copy has finished a round, and the other one was cut off in a longer one. The other
/// has more, so it takes over, and the first follows it as any copy would.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_copy_that_got_further_in_a_cut_off_round_takes_over() {
    for first_by_name in [true, false] {
        let (it, b) = three_copies(&format!("further-{first_by_name}")).await;
        let (further, behind) = match first_by_name {
            true => (&b, &it.c),
            false => (&it.c, &b),
        };
        a_row(&it, "first").await;
        behind.run_once().await.unwrap();
        a_row(&it, "second").await;
        round_of(2, &it, further).await;
        let (most, less) = (stated(&it, further).await, stated(&it, behind).await);
        assert_eq!(most.log_id, less.log_id);
        assert!(most.clock > less.clock, "{most:?} {less:?}");
        // It still reads on from its last whole round.
        assert!(further.placed("s0").unwrap().cursor_clock < less.clock);

        lose(&it.record_of_the_plane, &it.a, &[&b, &it.c]).await;
        assert_eq!(it.primary().await, further.node_id());
        for _ in 0..3 {
            for node in [further, behind] {
                let _ = node.run_once().await;
                node.report_all().await.unwrap();
            }
            it.reconcile().await;
        }
        assert!(further.placed("s0").unwrap().leads);
        for node in [further, behind] {
            assert_eq!(held_by(node).await.live_docs, ROWS + 2);
        }
        let copy = reported(&it, behind.node_id()).await;
        assert!(copy.ready && !copy.keeps_its_rows, "{copy:?}");
        b.stop();
        it.ended();
    }
}

/// Wherever the round is cut off, the copy states a place behind which it lacks nothing,
/// also while the round still runs, and reads on to the end afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_place_is_stated_wherever_the_round_is_cut_off() {
    for calls in 0..=5 {
        let (it, b) = three_copies(&format!("cut-off-after-{calls}")).await;
        let mut ends = vec![end_of_a(&it).await];
        a_row(&it, "first").await;
        ends.push(end_of_a(&it).await);
        a_delete(&it).await;
        ends.push(end_of_a(&it).await);
        a_row(&it, "second").await;
        ends.push(end_of_a(&it).await);

        let at = stated(&it, &b).await.clock;
        round_of(calls, &it, &b).await;
        let now = stated(&it, &b).await.clock;
        let range = match calls {
            0 => at..=at,
            // A document without its vector.
            1 => at + 1..=ends[1] - 1,
            2 => ends[1]..=ends[2] - 1,
            3 => ends[2]..=ends[3] - 1,
            4 => ends[2] + 1..=ends[3] - 1,
            // With the mark of the flush before the round.
            _ => ends[3]..=ends[3] + 1,
        };
        assert!(
            range.contains(&now),
            "{calls}: {now} in {range:?}, {ends:?}"
        );
        let copy = reported(&it, "b").await;
        assert_eq!((copy.rows_past_position, copy.parts_past_position), (0, 0));
        // While the round still runs, nothing of it is noted.
        b.update_placed("s0", |placed| placed.further = None)
            .unwrap();
        assert_eq!(stated(&it, &b).await.clock, now);

        b.run_once().await.unwrap();
        assert!(stated(&it, &b).await.clock >= ends[3]);
        assert_eq!(b.placed("s0").unwrap().further, None);
        assert_eq!(held_by(&b).await.live_docs, ROWS + 1);
        b.stop();
        it.ended();
    }
}

/// The further place stays over a restart that loses no row, and over one more round that
/// is cut off earlier.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_that_keeps_the_rows_keeps_the_place() {
    let (it, b) = three_copies("further-kept").await;
    a_row(&it, "first").await;
    a_delete(&it).await;
    round_of(3, &it, &b).await;
    let before = stated(&it, &b).await;
    let node = b.shards()["s0"].node.clone();
    node.flush_before_exit().await.kept.unwrap();
    let b = started_again(&it, &b).await;
    b.register().await.unwrap();
    let node = b.shards()["s0"].node.clone();
    node.rows_restored().await.unwrap();
    assert_eq!(stated(&it, &b).await, before);
    a_row(&it, "second").await;
    round_of(0, &it, &b).await;
    assert_eq!(stated(&it, &b).await, before);
    b.stop();
    it.ended();
}

/// The files of a copy at some time, which are what a crash leaves of it when nothing that
/// came later was flushed.
struct Files {
    dir: PathBuf,
    kept: PathBuf,
}

impl Files {
    fn of(node: &NodeAgent) -> Self {
        let dir = node.shard_dir("s0").unwrap();
        let kept = dir.ancestors().nth(4).unwrap().join("kept");
        let files = Self { dir, kept };
        files.copy(&files.dir, &files.kept);
        files
    }

    /// All but the agent's note, which stays the last one.
    fn copy(&self, from: &Path, to: &Path) {
        let note = std::fs::read(self.dir.join("placed.toml")).unwrap();
        let _ = std::fs::remove_dir_all(to);
        let mut copy = std::process::Command::new("cp");
        assert!(copy.arg("-a").args([from, to]).status().unwrap().success());
        std::fs::write(to.join("placed.toml"), note).unwrap();
    }

    /// The process of `node` ends, and another one opens these.
    async fn are_left(&self, it: &Move, node: &NodeAgent) -> NodeAgent {
        let any_port = |placed: &mut PlacedShard| placed.port = 0;
        node.update_placed("s0", any_port).unwrap();
        let shard = node.shards().remove("s0").unwrap();
        shard.stop().await;
        self.copy(&self.kept, &self.dir);
        let again = over(it.plane.clone(), node.inner.config.clone());
        assert_eq!(again.open_placed().await.unwrap(), ["s0"]);
        again.register().await.unwrap();
        again
    }
}

/// The plane has chosen the copy that got furthest, and its node stops before it hears of
/// that and loses what was not flushed. It leads, but names no record that it lost: the
/// copy that has them is not taken for one with nothing of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_lost_its_further_rows_does_not_claim_them() {
    let (it, b) = three_copies("further-lost").await;
    let before = Files::of(&it.c);
    a_row(&it, "first").await;
    b.run_once().await.unwrap();
    a_row(&it, "second").await;
    round_of(2, &it, &it.c).await;
    let at = it.c.placed("s0").unwrap().cursor_clock;
    let further = stated(&it, &it.c).await;
    assert!(further.clock > stated(&it, &b).await.clock);
    lose(&it.record_of_the_plane, &it.a, &[&b, &it.c]).await;
    assert_eq!(it.primary().await, "c");

    let c = before.are_left(&it, &it.c).await;
    c.run_once().await.unwrap();
    assert!(c.placed("s0").unwrap().leads);
    let health = held_by(&c).await;
    assert_eq!(health.live_docs, ROWS);
    let of_a = health
        .wal_took_in
        .iter()
        .filter(|it| it.log_id == further.log_id);
    let named: Vec<u64> = of_a.map(|it| it.end_clock).collect();
    assert_eq!(named, [at]);

    for _ in 0..3 {
        for node in [&c, &b] {
            let _ = node.run_once().await;
            node.report_all().await.unwrap();
        }
        it.reconcile().await;
    }
    assert_eq!(
        held_by(&b).await.live_docs,
        ROWS + 1,
        "an image went over it"
    );
    let refused = it.plan().await.refused_actions;
    let names_b = |reason: &str| reason.contains("\"b\"") && reason.contains("give-up-copy");
    assert!(refused.iter().any(|it| names_b(&it.reason)), "{refused:?}");
    c.stop();
    b.stop();
    it.ended();
}

/// After a crash the copy is back at its last whole round. Its next rounds can bring other
/// records, so the place that it lost does not come back with as many rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_place_does_not_come_back() {
    let (it, b) = three_copies("further-forgotten").await;
    let before = Files::of(&b);
    let at = stated(&it, &b).await;
    a_row(&it, "first").await;
    round_of(2, &it, &b).await;
    assert!(stated(&it, &b).await.clock > at.clock);
    let b = before.are_left(&it, &b).await;
    assert_eq!(stated(&it, &b).await, at);
    let placed = b.placed("s0").unwrap();
    assert!(placed.further.is_some());
    let node = b.shards()["s0"].node.clone();
    b.forgets_what_it_lost(&placed, &node).await.unwrap();
    assert_eq!(b.placed("s0").unwrap().further, None);
    round_of(0, &it, &b).await;
    assert_eq!(stated(&it, &b).await, at);
    b.stop();
    it.ended();
}

/// An image goes over the copy only if its source has what the copy got in the round that
/// was cut off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_image_without_the_further_rows_is_turned_down() {
    let (it, b) = three_copies("further-image").await;
    let at = stated(&it, &b).await;
    a_row(&it, "first").await;
    round_of(2, &it, &b).await;
    let further = stated(&it, &b).await;
    let node = b.shards()["s0"].node.clone();
    let from_c = ShardReplicaState {
        node_id: "c".into(),
        ..reported(&it, "c").await
    };
    for (end_clock, goes) in [(at.clock, false), (further.clock, true)] {
        let of_c = LogPosition {
            log_id: "the log of c".into(),
            clock: 50,
            took_in: vec![LogEnd {
                log_id: further.log_id.clone(),
                end_clock,
            }],
            ..Default::default()
        };
        let answer = b.lacks_rows_here(&node, &of_c, &from_c, true).await;
        assert_eq!(answer.is_ok(), goes, "{answer:?}");
    }
    b.stop();
    it.ended();
}

/// What a copy holds whose own log is in `wal_generation`.
fn held(wal_generation: u64, documents: u64, vectors: u64, deletes: u64) -> HealthResponse {
    HealthResponse {
        wal_clocked: true,
        wal_generation,
        wal_log_id: "own".into(),
        wal_high_watermark: 40,
        num_vectors: vectors,
        holds_vectors: vectors > 0,
        document_slots: documents,
        deleted_docs: deletes,
        ..Default::default()
    }
}

/// It held 5 rows at record 17, and got to record 22 in a round that was cut off.
fn cut_off_at_22() -> PlacedShard {
    let when = |documents, vectors, deletes| {
        let filled = Filled {
            documents,
            vectors,
            deletes,
        };
        HeldAtCursor::when(1, filled)
    };
    PlacedShard {
        installed: true,
        cursor_log: "a".into(),
        cursor_clock: 17,
        held_at_cursor: Some(when(5, 5, 1)),
        own_log_at_cursor: Some(OwnLog {
            generation: 1,
            log_id: "own".into(),
            clock: 30,
        }),
        further: Some(FurtherPlace {
            clock: 22,
            log_id: "b".into(),
            log_earlier: vec![EarlierLog {
                log_id: "a".into(),
                end_clock: 20,
            }],
            held: when(7, 6, 2),
        }),
        ..Default::default()
    }
}

/// The further place counts while the copy follows, holds what it held there, and its own
/// log is still the one that it was in.
#[test]
fn the_further_place_counts_while_the_copy_holds_as_much() {
    let placed = cut_off_at_22();
    let clock = |placed: &PlacedShard, health| placed.as_stated(&health).cursor_clock;
    assert_eq!(clock(&placed, held(1, 7, 6, 2)), 22);
    assert_eq!(clock(&placed, held(1, 9, 9, 3)), 22);
    let (then, now) = (&placed, placed.as_stated(&held(1, 7, 6, 2)));
    let logs: Vec<_> = now.has_read().into_iter().map(|it| it.end_clock).collect();
    assert_eq!((now.cursor_log.as_str(), logs), ("b", vec![20, 22]));
    assert_eq!((then.cursor_log.as_str(), then.has_read().len()), ("a", 1));
    for less in [held(1, 6, 9, 9), held(1, 9, 5, 9), held(1, 9, 9, 1)] {
        assert_eq!(clock(&placed, less), 17);
    }
    let compacted = HealthResponse {
        wal_log_id: "later".into(),
        wal_made_from: Some(LogOrigin {
            log_id: "own".into(),
            wal_generation: 1,
            end_clock: Some(40),
            clock: Some(8),
            ..Default::default()
        }),
        ..held(2, 7, 6, 2)
    };
    assert!(!placed.was_put_back(&compacted));
    assert_eq!(clock(&placed, compacted), 17);
    let past = placed.as_stated(&held(1, 8, 7, 2));
    let past = past.past_cursor(&held(1, 8, 7, 2));
    assert_eq!((past.whole_rows, past.parts), (1, 2));

    let mut elsewhere = placed.clone();
    elsewhere.holds(super::Held::of(&held(1, 7, 6, 2)));
    assert_eq!(elsewhere.further, None, "the cursor can be in another log");

    let leads = PlacedShard {
        leads: true,
        ..placed.clone()
    };
    assert_eq!(clock(&leads, held(1, 9, 9, 3)), 17);
    let read_on = PlacedShard {
        cursor_clock: 25,
        ..placed.clone()
    };
    assert_eq!(clock(&read_on, held(1, 9, 9, 3)), 25);
    let put_back = HealthResponse {
        wal_high_watermark: 29,
        ..held(1, 9, 9, 3)
    };
    assert_eq!(clock(&placed, put_back), 17);
}

/// Rows that are a vector alone stand before the next document, which takes a row behind
/// them. A copy counts the documents of a round by their rows then, or it states records
/// that it lacks and takes over from one that has them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documents_behind_vectors_alone_are_not_stated_before_they_came() {
    let (it, b) = three_copies("behind-vectors-alone").await;
    let keys = |name: &str, n| (0..n).map(|i| format!("{name}{i}")).collect::<Vec<_>>();
    add_vectors_of(&it.old_addr, &keys("alone", 5))
        .await
        .unwrap();
    a_row(&it, "behind").await;
    a_delete(&it).await;
    it.c.run_once().await.unwrap();
    let before = end_of_a(&it).await;
    let documents = keys("document", 3);
    for key in &documents {
        add_documents_of(&it.old_addr, std::slice::from_ref(key))
            .await
            .unwrap();
    }
    let end = end_of_a(&it).await;
    // A row is open until its vector comes, and a round stops before it.
    add_vectors_of(&it.old_addr, &documents).await.unwrap();

    // One copy gets the documents. The other one's round, a longer one, ends before them.
    round_of(1, &it, &it.c).await;
    round_of(4, &it, &b).await;
    let of_b = stated(&it, &b).await.clock;
    let of_c = stated(&it, &it.c).await.clock;
    lose(&it.record_of_the_plane, &it.a, &[&b, &it.c]).await;
    let primary = it.primary().await;
    for _ in 0..4 {
        for node in [&b, &it.c] {
            let _ = node.run_once().await;
            node.report_all().await.unwrap();
        }
        it.reconcile().await;
    }
    for node in [&b, &it.c] {
        assert_eq!(held_by(node).await.document_slots, ROWS + 9);
    }
    assert_eq!(of_c, end);
    assert!(
        of_b <= before,
        "b states record {of_b}, and has them up to {before}"
    );
    assert_eq!(primary, "c");
    b.stop();
    it.ended();
}
