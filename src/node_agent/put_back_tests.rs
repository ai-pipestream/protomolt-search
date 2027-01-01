//! An operator puts a backup onto a copy. Nobody writes to the copy's record then, and it
//! says how far the rows had read that are gone.

use super::host::node_health;
use super::lead_tests::{started_again, two_copies};
use super::lost_rows_tests::force;
use super::moves_tests::Move;
use super::place::Held;
use super::split::retry_tests::{add_rows, copied, directory, install_from};
use super::takeover_tests::texts_at;
use super::{NodeAgent, PlacedShard};
use crate::pb::{HealthResponse, LogEnd, LogOrigin, ShardReplicaRole, ShardReplicaState};

async fn record_of(it: &Move, node: &NodeAgent) -> ShardReplicaState {
    let copies = it.plan().await.replicas;
    let mut copies = copies.into_iter();
    copies.find(|copy| copy.node_id == node.node_id()).unwrap()
}

/// `a` has one row more than the backup, and `c` has read it.
async fn with_a_backup(tag: &str) -> (std::sync::Arc<Move>, String, impl Sized) {
    let it = two_copies(tag).await;
    let addr = it.a.shard_addr("s0").unwrap();
    let dir = directory(&format!("{tag}-backup"));
    let (node, backup, server) = copied(dir.join("backup"), &addr).await;
    add_rows(&addr, &["after the backup".into()]).await.unwrap();
    it.c.run_once().await.unwrap();
    for node in [&it.a, &it.c] {
        node.report_all().await.unwrap();
    }
    (it, backup, (node, server, dir))
}

async fn has_the_later_row(addr: &str) -> bool {
    let texts = texts_at(addr).await;
    texts.iter().any(|it| it.contains("after the backup"))
}

/// The primary is lost, and the backup goes onto the copy that the plane has promoted,
/// before its node has heard of that, or after its node started again. When the old
/// primary is back, its copy has the only row that the backup lacks: it stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_on_a_promoted_copy_claims_no_row_of_the_lost_primary() {
    for starts_again in [false, true] {
        let tag = format!("backup-on-promoted-{starts_again}");
        let (it, backup, _server) = with_a_backup(&tag).await;
        it.lose(&it.a).await;
        assert_eq!(it.primary().await, "c");
        install_from(&it.c.shard_addr("s0").unwrap(), &backup).await;
        let again = match starts_again {
            true => Some(started_again(&it, &it.c).await),
            false => None,
        };
        let c = again.as_ref().unwrap_or(&it.c);
        c.register().await.unwrap();
        c.run_once().await.unwrap();
        assert!(c.placed("s0").unwrap().leads);
        let c_addr = c.shard_addr("s0").unwrap();
        add_rows(&c_addr, &["on c".into()]).await.unwrap();
        assert!(!has_the_later_row(&c_addr).await, "the backup has it");

        it.a.register().await.unwrap();
        for _ in 0..3 {
            for node in [&it.a, c] {
                node.report_all().await.unwrap();
                let _ = node.run_once().await;
            }
            it.reconcile().await;
        }
        let a_addr = it.a.shard_addr("s0").unwrap();
        assert!(has_the_later_row(&a_addr).await, "an image went over it");
        let refused = it.plan().await.refused_actions;
        let names_a = |reason: &String| reason.contains("\"a\"") && reason.contains("give-up-copy");
        assert!(refused.iter().any(|it| names_a(&it.reason)), "{refused:?}");
        c.stop();
        it.ended();
    }
}

/// While the primary lives, such a copy counts as none and takes no image by itself. It
/// says no place, and an operator can still have it lead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_on_a_copy_that_follows_is_for_the_operator_to_decide() {
    let (it, backup, _server) = with_a_backup("backup-on-copy").await;
    let c_addr = it.c.shard_addr("s0").unwrap();
    install_from(&c_addr, &backup).await;
    for _ in 0..3 {
        it.c.report_all().await.unwrap();
        let c = record_of(&it, &it.c).await;
        assert!(!c.ready && c.keeps_its_rows, "{c:?}");
        assert_eq!(c.log_position, None);
        let _ = it.c.run_once().await;
        it.reconcile().await;
    }
    // Nor by an action from before the backup.
    let primary = record_of(&it, &it.a).await;
    let refused = it.c.catch_up("s0", &primary, 1, None).await;
    let refused = refused.err().expect("the copy read on");
    assert!(refused.contains("were replaced since"), "{refused}");
    let (plan, node) = (it.plan().await, it.c.served("s0").unwrap().node);
    let action = it.record_of_the_plane.order_copy("s0", "c");
    let refused = it.c.take_image(&action, &primary, &plan, &node).await;
    let refused = refused.expect_err("an image went over the backup");
    assert!(refused.contains("had its rows replaced"), "{refused}");
    assert!(!has_the_later_row(&c_addr).await);

    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "a", "nothing shows what c has");
    force(&it.plane, "c").await;
    it.c.run_once().await.unwrap();
    it.c.report_all().await.unwrap();
    let c = record_of(&it, &it.c).await;
    assert!(c.role() == ShardReplicaRole::Primary && c.ready, "{c:?}");
    add_rows(&c_addr, &["on c".into()]).await.unwrap();
    it.a.stop();
    it.ended();
}

/// A copy that never caught up gets a backup, and an operator has it lead. Only its report
/// says that it keeps its rows, its record has no reason: it is ready all the same, and
/// the searches go to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forced_copy_with_a_backup_is_ready_with_no_mark_on_record() {
    let (it, backup, _server) = with_a_backup("backup-then-force").await;
    let c_addr = it.c.shard_addr("s0").unwrap();
    let never = it.c.update_placed("s0", |placed| placed.ready = false);
    never.unwrap();
    install_from(&c_addr, &backup).await;
    it.c.report_all().await.unwrap();
    let c = record_of(&it, &it.c).await;
    assert!(!c.ready && c.keeps_its_rows, "{c:?}");
    it.lose(&it.a).await;
    force(&it.plane, "c").await;
    let on_record = it.c.placed("s0").unwrap();
    assert_eq!(on_record.keeps_its_rows, "");
    it.c.report_all().await.unwrap();
    assert!(record_of(&it, &it.c).await.ready, "before it leads");
    it.c.lead_once().await.unwrap();
    assert!(it.c.placed("s0").unwrap().ready, "on its record");
    it.c.report_all().await.unwrap();
    let plan = it.plan().await;
    assert!(record_of(&it, &it.c).await.ready, "{plan:?}");
    assert_eq!(plan.topology[0].addr, c_addr, "{plan:?}");
    it.a.stop();
    it.ended();
}

/// A backup that comes when a round has read its records, and before the copy notes them,
/// is not taken for what the round brought.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_at_the_end_of_a_round_is_seen() {
    let (it, backup, _server) = with_a_backup("backup-in-a-round").await;
    let primary = record_of(&it, &it.a).await;
    let c_addr = it.c.shard_addr("s0").unwrap();
    // The round waits for the role of the copy to note where it stands.
    let role = it.c.role_of("s0").await;
    let c = it.c.clone();
    let round = tokio::spawn(async move { c.catch_up("s0", &primary, 1, None).await.map(drop) });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!round.is_finished(), "the round noted its place already");
    install_from(&c_addr, &backup).await;
    drop(role);
    let refused = round.await.unwrap().expect_err("the copy noted the place");
    assert!(refused.contains("were replaced since"), "{refused}");
    it.c.report_all().await.unwrap();
    let c = record_of(&it, &it.c).await;
    assert!(
        !c.ready && c.keeps_its_rows && c.log_position.is_none(),
        "{c:?}"
    );
    it.a.stop();
    it.ended();
}

/// The agent lays an image in between its look at the record and the one at the rows: the
/// two are of different logs, and the report goes by the later record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_report_during_an_image_does_not_take_it_for_a_backup() {
    let it = two_copies("report-during-an-image").await;
    let mut before = it.c.served("s0").unwrap();
    let noted = before.placed.as_mut().unwrap();
    noted.own_log_at_cursor.as_mut().unwrap().log_id = "before the image".into();
    let plan = it.plan().await;
    let says = it.c.replica_state(&before, &plan).await.unwrap().unwrap();
    assert!(says.ready && !says.keeps_its_rows, "{says:?}");
    assert!(says.log_position.is_some(), "{says:?}");
    it.a.stop();
    it.ended();
}

/// A backup comes right after the copy's own image, and before the copy notes that one: it
/// is not taken for the image.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_right_after_an_image_is_seen() {
    let (it, backup, _server) = with_a_backup("backup-over-an-image").await;
    let action = it.record_of_the_plane.order_copy("s0", "c");
    let source = record_of(&it, &it.a).await;
    let node = it.c.served("s0").unwrap().node;
    for is_replaced in [false, true] {
        if is_replaced {
            let (to, from) = (it.c.shard_addr("s0").unwrap(), backup.clone());
            let puts_back = std::sync::Arc::new(move || {
                let (to, from) = (to.clone(), from.clone());
                let puts_back = async move { install_from(&to, &from).await };
                Box::pin(puts_back)
                    as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            });
            it.c.set_at_point(super::TestPoint::AfterSwap, puts_back);
        }
        let plan = it.plan().await;
        let laid_in = it.c.take_image(&action, &source, &plan, &node).await;
        laid_in.unwrap();
        let has_it = has_the_later_row(&it.c.shard_addr("s0").unwrap()).await;
        assert_eq!(has_it, !is_replaced);
        it.c.report_all().await.unwrap();
        let c = record_of(&it, &it.c).await;
        let states_it = (c.ready, c.keeps_its_rows, c.log_position.is_some());
        assert_eq!(states_it, (has_it, !has_it, has_it), "{c:?}");
    }
    it.a.stop();
    it.ended();
}

/// A restart of the copy and rows that it reads say nothing against its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_started_again_has_its_place() {
    let (it, _, _server) = with_a_backup("place-restarts").await;
    let a_addr = it.a.shard_addr("s0").unwrap();
    let mut c = started_again(&it, &it.c).await;
    for round in 0..3 {
        c.register().await.unwrap();
        c.report_all().await.unwrap();
        let record = record_of(&it, &c).await;
        assert!(record.ready && record.log_position.is_some(), "{record:?}");
        add_rows(&a_addr, &[format!("round {round}")])
            .await
            .unwrap();
        c.run_once().await.unwrap();
        let held = node_health(&c.shard_addr("s0").unwrap(), Default::default()).await;
        assert!(c.placed("s0").unwrap().has_its_place(&held.unwrap()));
        c = started_again(&it, &c).await;
    }
    c.stop();
    it.ended();
}

/// The copy's own log has every record up to where it stood at the note: by its name, an
/// earlier one, the log a compaction made it from, or one that an image brought.
#[test]
fn the_place_counts_while_the_copys_own_log_reaches_as_far() {
    let log = |log_id: &str, clock| HealthResponse {
        wal_clocked: true,
        wal_generation: 1,
        wal_log_id: log_id.into(),
        wal_high_watermark: clock,
        num_vectors: 5,
        document_slots: 5,
        ..Default::default()
    };
    let end = |end_clock| LogEnd {
        log_id: "own".into(),
        end_clock,
    };
    let earlier = |end_clock| HealthResponse {
        wal_earlier_logs: vec![end(end_clock)],
        ..log("later", 30)
    };
    let took_in = |end_clock| HealthResponse {
        wal_took_in: vec![end(end_clock)],
        ..log("image", 30)
    };
    let compacted = |end_clock| HealthResponse {
        wal_generation: 2,
        wal_made_from: Some(LogOrigin {
            wal_generation: 1,
            log_id: "own".into(),
            end_clock: Some(end_clock),
            clock: Some(8),
            earlier: Vec::new(),
            quiet_since: None,
        }),
        ..log("compacted", 30)
    };
    let mut placed = PlacedShard {
        installed: true,
        ..Default::default()
    };
    placed.holds(Held::of(&log("own", 20)));
    for (now, has_it) in [
        (log("own", 20), true),
        (log("own", 21), true),
        (log("own", 19), false),
        (log("other", 20), false),
        (earlier(20), true),
        (earlier(19), false),
        (took_in(20), true),
        (took_in(19), false),
        (compacted(20), true),
        (compacted(19), false),
    ] {
        assert_eq!(placed.has_its_place(&now), has_it, "{now:?}");
        assert_eq!(placed.was_put_back(&now), !has_it);
    }
    let other = log("other", 20);
    let leads = PlacedShard {
        leads: true,
        ..placed.clone()
    };
    let waits = PlacedShard {
        installed: false,
        ..placed.clone()
    };
    assert!(!leads.was_put_back(&other) && !waits.was_put_back(&other));
    let noted_before = PlacedShard {
        own_log_at_cursor: None,
        ..placed
    };
    assert!(noted_before.has_its_place(&other));
}

/// A copy that writes no log, at the note or now, is judged by what it holds.
#[test]
fn without_a_log_the_counts_tell_rows_that_were_put_back() {
    let held = |wal_clocked, vectors, deleted_docs| HealthResponse {
        wal_clocked,
        wal_log_id: if wal_clocked {
            "own".into()
        } else {
            String::new()
        },
        num_vectors: vectors,
        holds_vectors: true,
        document_slots: 5,
        deleted_docs,
        ..Default::default()
    };
    for (then_logs, now_logs) in [(false, false), (true, false), (false, true)] {
        let mut placed = PlacedShard::default();
        placed.holds(Held::of(&held(then_logs, 5, 1)));
        for (vectors, deleted, has_it) in [(5, 1, true), (5, 2, true), (4, 1, false), (5, 0, false)]
        {
            let now = held(now_logs, vectors, deleted);
            assert_eq!(placed.has_its_place(&now), has_it, "{now:?}");
        }
    }
}

/// A backup that came over an image before the image was noted: the copy's own log doesn't
/// name the one of the image as read, and without a log it has fewer rows.
#[test]
fn what_is_noted_with_an_image_is_what_the_image_has() {
    let manifest = crate::snapshot_repository::RepositoryManifest {
        wal_log_id: "source".into(),
        wal_high_watermark: 9,
        ..crate::snapshot_repository::tests::manifest()
    };
    let here = |wal_clocked, holds_vectors, rows, has_read| HealthResponse {
        holds_vectors,
        wal_clocked,
        wal_log_id: "own".into(),
        num_vectors: rows,
        document_slots: rows,
        wal_took_in: vec![LogEnd {
            log_id: "source".into(),
            end_clock: has_read,
        }],
        ..Default::default()
    };
    for (now, has_it) in [
        (here(true, true, 2, 9), true),
        (here(true, true, 2, 8), false),
        (here(false, true, 2, 0), true),
        (here(false, true, 1, 0), false),
        // A shard of words alone.
        (here(false, false, 2, 0), true),
        (here(false, false, 1, 0), false),
    ] {
        let mut placed = PlacedShard::default();
        placed.holds(Held::of_image(&now, &manifest));
        assert_eq!(placed.has_its_place(&now), has_it, "{now:?}");
    }
}
