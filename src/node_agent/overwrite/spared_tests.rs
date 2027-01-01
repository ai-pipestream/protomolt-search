//! Copies that still catch up and can have records that their primary lacks. The plane plans
//! no image for them, so no image tells their nodes.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::node_agent::closed_tests::over;
use crate::node_agent::lead_tests::{started_again, two_copies};
use crate::node_agent::lost_rows_tests::force;
use crate::node_agent::moves_tests::{lose, Move};
use crate::node_agent::place::further_tests::round_of;
use crate::node_agent::split::retry_tests::{add_rows, directory, filled};
use crate::node_agent::takeover_tests::{seal_at, texts_at};
use crate::node_agent::{NodeAgent, PlacedShard};
use crate::pb::{ClusterPlan, ForcePromoteReplicaRequest, ShardReplicaRole, ShardReplicaState};

fn copy_dir(from: &Path, to: &Path) {
    let copied = std::process::Command::new("cp")
        .arg("-a")
        .args([from, to])
        .status();
    assert!(copied.unwrap().success());
}

/// The files of `a` as they are now.
async fn saved(a: &NodeAgent, name: &str) -> PathBuf {
    // Another test can take the port until they are put back.
    a.update_placed("s0", |placed| placed.port = 0).unwrap();
    seal_at(&a.shard_addr("s0").unwrap()).await;
    let dir = a.inner.config.data_dir.parent().unwrap();
    let files = dir.join(name);
    copy_dir(&a.inner.config.data_dir, &files);
    files
}

/// `a` starts again with these `files`.
async fn put_back(it: &Move, a: &NodeAgent, files: &Path) -> NodeAgent {
    let dir = &a.inner.config.data_dir;
    let shard = a.shards().remove("s0").unwrap();
    shard.stop().await;
    std::fs::remove_dir_all(dir).unwrap();
    copy_dir(files, dir);
    let a = over(it.plane.clone(), a.inner.config.clone());
    assert_eq!(a.open_placed().await.unwrap(), ["s0"]);
    a.takes_writes_for(&["s0"]);
    a.register().await.unwrap();
    a.report_all().await.unwrap();
    a
}

async fn write(a: &NodeAgent, row: &str) {
    let addr = a.shard_addr("s0").unwrap();
    add_rows(&addr, &[row.to_string()]).await.unwrap();
}

async fn has(node: &NodeAgent, row: &str) -> bool {
    let texts = texts_at(&node.shard_addr("s0").unwrap()).await;
    texts.iter().any(|it| it.contains(row))
}

fn of(plan: &ClusterPlan, node: &NodeAgent) -> ShardReplicaState {
    let mut copies = plan.replicas.iter();
    let copy = copies.find(|copy| copy.node_id == node.node_id());
    copy.unwrap().clone()
}

fn note_of(c: &NodeAgent) -> String {
    c.placed("s0").unwrap().keeps_its_rows
}

/// `c` has read a row of `a` and was never ready. Also the files of `a` from before that row.
async fn with_a_copy_catching_up(tag: &str) -> (Arc<Move>, PathBuf) {
    let it = two_copies(tag).await;
    it.c.run_once().await.unwrap();
    let files = saved(&it.a, "a-before").await;
    write(&it.a, "only on c").await;
    it.c.run_once().await.unwrap();
    let never = it.c.update_placed("s0", |placed| placed.ready = false);
    never.unwrap();
    for node in [&it.a, &it.c] {
        node.report_all().await.unwrap();
    }
    (it, files)
}

/// The files of `a` are put back from before that row, and it goes on.
async fn with_a_restored_primary(tag: &str) -> (Arc<Move>, NodeAgent) {
    let (it, files) = with_a_copy_catching_up(tag).await;
    let a = put_back(&it, &it.a, &files).await;
    write(&a, "after the restore").await;
    a.report_all().await.unwrap();
    it.reconcile().await;
    (it, a)
}

async fn forced_without_a_word(it: &Move) -> tonic::Status {
    let request = ForcePromoteReplicaRequest {
        shard_id: "s0".into(),
        node_id: "c".into(),
        ..Default::default()
    };
    let asked = it.control().force_promote_replica(request).await;
    asked.expect_err("nobody has said that rows can go")
}

/// The restored primary is lost: before or after the node of `c` has looked at it. The
/// operator hears how much `c` has that the primary lacked and how much it lacks, and can
/// have it lead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_past_a_restored_primary_leads_by_force() {
    for looked_before in [true, false] {
        let tag = format!("spared-{looked_before}");
        let (it, a) = with_a_restored_primary(&tag).await;
        let plan = it.plan().await;
        assert!(plan.actions.is_empty(), "{:?}", plan.actions);
        assert!(!of(&plan, &it.c).keeps_its_rows);
        if looked_before {
            let says = it.c.run_once().await.unwrap_err();
            assert!(says.contains("went on from it"), "{says}");
        }
        let (of_a, of_c) = (of(&plan, &a), of(&plan, &it.c));
        lose(&it.record_of_the_plane, &a, &[&it.c]).await;
        let shard = a.shards().remove("s0").unwrap();
        shard.stop().await;
        let says = it.c.run_once().await;
        assert_eq!(says.is_ok(), looked_before, "{says:?}");
        it.c.run_once().await.unwrap();
        it.c.report_all().await.unwrap();
        it.reconcile().await;

        let (from, to) = (of_a.log_position.unwrap(), of_c.log_position.unwrap());
        let mut before = from.earlier.iter().filter(|it| it.log_id == to.log_id);
        let end = before.next().unwrap().end_clock;
        let (has_more, lacks) = (to.clock - end, from.clock - end);
        assert!(has_more > 0 && lacks > 0, "{from:?} {to:?}");
        let of_both = format!("{has_more} past record {end}, where the primary's log went on");
        let lost = format!("wrote in the {lacks} records after that, up to its last report");
        let plan = it.plan().await;
        assert_eq!(of(&plan, &a).role(), ShardReplicaRole::Primary);
        let told = plan.refused_actions.iter().map(|it| it.reason.clone());
        let told = told.collect::<Vec<_>>().join("\n");
        let asked = forced_without_a_word(&it).await;
        for said in [told.as_str(), asked.message()] {
            assert!(said.contains(&of_both) && said.contains(&lost), "{said}");
        }
        assert!(told.contains("ForcePromoteReplica"), "{told}");

        force(&it.plane, "c").await;
        it.c.run_once().await.unwrap();
        it.c.report_all().await.unwrap();
        let plan = it.plan().await;
        let c = of(&plan, &it.c);
        assert!(c.role() == ShardReplicaRole::Primary && c.ready, "{c:?}");
        assert_eq!(plan.topology[0].addr, it.c.shard_addr("s0").unwrap());
        let forced = plan.forced_promotions.last().unwrap();
        assert_eq!(forced.records_given_up, Some(lacks));
        assert!(has(&it.c, "only on c").await);
        write(&it.c, "on c").await;
        it.ended();
    }
}

/// The last round of the copy was cut off, and only the place that it got to in that round
/// is past where the log of the restored primary went on. It is noted by that place, with
/// the primary there and with the primary lost, and an operator can have it lead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_whose_round_was_cut_off_past_a_restored_primary_leads_by_force() {
    for is_there in [true, false] {
        let it = two_copies(&format!("spared-further-{is_there}")).await;
        it.c.run_once().await.unwrap();
        let files = saved(&it.a, "a-before").await;
        write(&it.a, "only on c").await;
        round_of(2, &it, &it.c).await;
        let never = it.c.update_placed("s0", |placed| placed.ready = false);
        never.unwrap();
        it.c.report_all().await.unwrap();
        let a = put_back(&it, &it.a, &files).await;
        write(&a, "after the restore").await;
        a.report_all().await.unwrap();

        let plan = it.plan().await;
        let stands_at = of(&plan, &it.c).log_position.unwrap();
        let primary = of(&plan, &a).log_position.unwrap();
        let mut before = primary.earlier.iter();
        let went_on = before.find(|it| it.log_id == stands_at.log_id).unwrap();
        let read_to = it.c.placed("s0").unwrap().cursor_clock;
        assert!(read_to <= went_on.end_clock, "{read_to} {went_on:?}");
        assert!(stands_at.clock > went_on.end_clock, "{stands_at:?}");

        if is_there {
            it.c.run_once().await.unwrap_err();
            assert!(note_of(&it.c).contains("went on from it"));
        }
        lose(&it.record_of_the_plane, &a, &[&it.c]).await;
        let shard = a.shards().remove("s0").unwrap();
        shard.stop().await;
        let _ = it.c.run_once().await;
        let note = note_of(&it.c);
        let place = format!("stands at record {} of", stands_at.clock);
        assert!(note.contains(&place), "{note:?} {place}");
        it.c.report_all().await.unwrap();

        force(&it.plane, "c").await;
        it.c.run_once().await.unwrap();
        it.c.report_all().await.unwrap();
        let c = of(&it.plan().await, &it.c);
        assert!(c.role() == ShardReplicaRole::Primary && c.ready, "{c:?}");
        assert!(has(&it.c, "only on c").await);
        write(&it.c, "on c").await;
        it.ended();
    }
}

/// A copy that is ready or leads is not looked at: the note would take it out of use. Nor is
/// one without a whole image on record, as after a kill while one went over it, and no
/// operator can have that one lead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_half_copy_past_a_restored_primary_is_not_forced() {
    let (it, a) = with_a_restored_primary("spared-half").await;
    let primary = of(&it.plan().await, &a);
    for (ready, leads) in [(true, false), (false, true)] {
        let is_now = |placed: &mut PlacedShard| (placed.ready, placed.leads) = (ready, leads);
        it.c.update_placed("s0", is_now).unwrap();
        it.c.looks_for_rows_of_its_own(&primary).await.unwrap();
        assert_eq!(note_of(&it.c), "", "ready {ready} leads {leads}");
    }
    let follows = |placed: &mut PlacedShard| placed.leads = false;
    it.c.update_placed("s0", follows).unwrap();
    let cut_off = it.c.update_placed("s0", |placed| placed.installed = false);
    cut_off.unwrap();
    it.c.run_once().await.unwrap();
    lose(&it.record_of_the_plane, &a, &[&it.c]).await;
    let shard = a.shards().remove("s0").unwrap();
    shard.stop().await;
    it.c.run_once().await.unwrap();
    assert_eq!(note_of(&it.c), "");
    it.c.report_all().await.unwrap();
    let request = ForcePromoteReplicaRequest {
        shard_id: "s0".into(),
        node_id: "c".into(),
        accept_record_loss: true,
        ..Default::default()
    };
    let refused = it.control().force_promote_replica(request).await;
    let refused = refused.unwrap_err();
    assert!(
        refused.message().contains("can lack any part"),
        "{refused:?}"
    );
    it.ended();
}

/// A copy that is only behind is never noted: with its primary there, with one that started
/// again and was lost before it reported the new name of its log, and with one that is to
/// lead and does not yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_is_only_behind_is_not_noted() {
    let (it, _) = with_a_copy_catching_up("spared-behind").await;
    write(&it.a, "not on c yet").await;
    let reported = of(&it.plan().await, &it.a);
    it.c.looks_for_rows_of_its_own(&reported).await.unwrap();
    assert_eq!(note_of(&it.c), "");

    let a = started_again(&it, &it.a).await;
    a.takes_writes_for(&["s0"]);
    write(&a, "under another name").await;
    let addr = a.shard_addr("s0").unwrap();
    let now = ShardReplicaState {
        addr: addr.clone(),
        ..reported.clone()
    };
    let _ = it.c.catch_up("s0", &now, 1, None).await.unwrap();
    assert!(has(&it.c, "under another name").await);
    let never = it.c.update_placed("s0", |placed| placed.ready = false);
    never.unwrap();
    let stands_in = it.c.placed("s0").unwrap().cursor_log;
    assert_ne!(stands_in, reported.log_position.clone().unwrap().log_id);
    it.c.looks_for_rows_of_its_own(&now).await.unwrap();
    let shard = a.shards().remove("s0").unwrap();
    shard.stop().await;
    it.c.looks_for_rows_of_its_own(&now).await.unwrap();
    assert_eq!(note_of(&it.c), "");

    // As a copy that the plane has chosen: it follows still, and names no log as read. And
    // a primary that began anew: the plane says what becomes of its copies.
    let anew = directory("spared-behind-anew");
    let (_node, began_anew, _server) = filled(anew.join("s0")).await;
    for addr in [it.c.shard_addr("s0").unwrap(), began_anew] {
        let other = ShardReplicaState {
            addr,
            ..reported.clone()
        };
        it.c.looks_for_rows_of_its_own(&other).await.unwrap();
        assert_eq!(note_of(&it.c), "");
    }
    std::fs::remove_dir_all(anew).unwrap();
    it.ended();
}

/// The note goes by what the primary said at one moment. Once the primary has every record
/// again, the next look takes the note back, also after a start of the node, and the copy
/// reads on and is ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_goes_off_once_the_primary_has_every_record_again() {
    for (starts_again, is_gone) in [(false, false), (true, false), (true, true)] {
        let tag = format!("spared-again-{starts_again}-{is_gone}");
        let (it, before) = with_a_copy_catching_up(&tag).await;
        let whole = saved(&it.a, "a-whole").await;
        let a = put_back(&it, &it.a, &before).await;
        write(&a, "after the wrong files").await;
        a.report_all().await.unwrap();
        it.reconcile().await;
        let mut wrong = of(&it.plan().await, &a);
        if is_gone {
            // The note goes by the last report then.
            wrong.addr = "http://127.0.0.1:1".into();
        }
        let noted = it.c.looks_for_rows_of_its_own(&wrong).await;
        noted.unwrap_err();
        assert_ne!(note_of(&it.c), "");
        it.c.report_all().await.unwrap();

        let a = put_back(&it, &a, &whole).await;
        write(&a, "after the right files").await;
        let again = match starts_again {
            true => Some(started_again(&it, &it.c).await),
            false => None,
        };
        let c = again.as_ref().unwrap_or(&it.c);
        c.register().await.unwrap();
        assert_ne!(note_of(c), "", "a start takes it off");
        let primary = of(&it.plan().await, &a);
        c.looks_for_rows_of_its_own(&primary).await.unwrap();
        assert_eq!(note_of(c), "");
        for _ in 0..3 {
            for node in [&a, c] {
                node.report_all().await.unwrap();
                let _ = node.run_once().await;
            }
            it.reconcile().await;
        }
        let state = of(&it.plan().await, c);
        assert!(state.ready && !state.keeps_its_rows, "{state:?}");
        for row in ["only on c", "after the right files"] {
            assert!(has(c, row).await, "{row}");
        }
        assert!(!has(c, "after the wrong files").await);
        a.stop();
        c.stop();
        it.ended();
    }
}
