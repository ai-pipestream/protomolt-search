//! A backup loaded into a shard that has a copy already. The copy's log names a
//! record (at least the vector backend's) and the backup's log names none of the
//! copy's, so nothing shows that the copy lacks nothing: it may hold rows that the
//! restore cut. It keeps its files and gets no searches until an operator gives it
//! up; then it takes the image. On main the image went over it.

use super::closed_tests::over;
use super::empty_start_tests::Pair;
use super::host::node_health;
use super::split::retry_tests::{directory, empty, filled, install_from, ROWS};
use super::NodeAgent;
use crate::pb::ShardReplicaState;

/// `a` reports its shard without the place in its log, as one whose log can't be written.
async fn reports_no_place(a: &NodeAgent) {
    let plan = a.plan().await.unwrap();
    let look = || async {
        let shard = a.served("s0").ok_or("s0 is not served")?;
        let report = a.replica_state(&shard, &plan).await?;
        Ok(report.map(|report| ShardReplicaState {
            log_position: None,
            ..report
        }))
    };
    let mut turn = a.turn().await;
    assert!(a.send_report(&mut turn, look).await.unwrap());
}

/// Another log is in the shard of `a`, and `c` keeps its files. The plan sends it no image
/// while the logs show that it can have records of its own. When `a` says nothing of its
/// log, the node of `c` turns the image down. Either way no search goes to `c`, and the
/// plan names the way out.
async fn assert_c_keeps_its_files(it: &Pair, names_its_log: bool) {
    match names_its_log {
        true => {
            // The second one is surely from after what `c` said.
            for _ in 0..2 {
                it.a.report_all().await.unwrap();
            }
        }
        false => reports_no_place(&it.a).await,
    }
    let refused = it.c.run_once().await.unwrap_err();
    for said in ["restored from a backup", "give-up-copy --data-dir="] {
        assert_eq!(refused.contains(said), !names_its_log, "{refused}");
    }
    it.c.report_all().await.unwrap();
    let c = it.record_of("c").await;
    assert_eq!((c.ready, c.keeps_its_rows), (names_its_log, !names_its_log));
    let plan = it.c.plan().await.unwrap();
    assert_eq!(plan.topology[0].replica, "", "{plan:?}");
    let mut named = plan.refused_actions.iter();
    let is_named = named.any(|it| it.reason.contains("give-up-copy --data-dir="));
    assert!(is_named, "{plan:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_a_shard_loaded_from_a_backup_is_given_up_and_takes_it() {
    for (tag, names_its_log) in [("plan", true), ("node", false)] {
        loaded_from_a_backup(tag, names_its_log).await;
    }
}

async fn loaded_from_a_backup(tag: &str, names_its_log: bool) {
    let dir = directory(&format!("restore-with-a-copy-{tag}"));
    let (_, backup, _other) = filled(dir.join("other")).await;
    let (node, addr, _) = empty(dir.join("source")).await;
    let it = Pair::of(dir, 2, node, addr.clone(), 0).await;
    install_from(&addr, &backup).await;
    assert_c_keeps_its_files(&it, names_its_log).await;

    let shard = it.c.shards().remove("s0").unwrap();
    shard.stop().await;
    let data = it.c.inner.config.data_dir.clone();
    let away = data.parent().unwrap().join("s0-moved-away");
    std::fs::rename(data.join("unnamed/shards/s0"), &away).unwrap();
    super::give_up_copy(&data, "", "s0").unwrap();
    let c = over(it.plane.clone(), it.c.inner.config.clone());
    c.open_placed().await.unwrap();
    c.register().await.unwrap();
    for _ in 0..4 {
        let _ = it.a.report_all().await;
        let _ = c.run_once().await;
        let _ = c.report_all().await;
    }
    let c_addr = c.shard_addr("s0").unwrap();
    let rows = node_health(&c_addr, Default::default())
        .await
        .unwrap()
        .bm25_docs;
    let record = it.record_of("c").await;
    c.stop();
    it.end();
    assert_eq!(rows, ROWS);
    assert!(record.ready && !record.keeps_its_rows, "{record:?}");
}

/// The wrong backup goes into the primary first, then the right one. The copy keeps its
/// rows after the first; after the second it lacks nothing and has nothing of its own,
/// so it is a ready copy again without an operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_right_backup_after_a_wrong_one_brings_the_copy_back() {
    for (tag, names_its_log) in [("plan", true), ("node", false)] {
        let dir = directory(&format!("right-after-wrong-{tag}"));
        let (_, wrong, _other) = filled(dir.join("other")).await;
        let (node, addr, _) = filled(dir.join("source")).await;
        let it = Pair::of(dir.clone(), 2, node, addr.clone(), ROWS).await;
        let (_, right, _right) = empty(dir.join("right")).await;
        install_from(&right, &addr).await;
        install_from(&addr, &wrong).await;
        assert_c_keeps_its_files(&it, names_its_log).await;

        install_from(&addr, &right).await;
        for _ in 0..4 {
            let _ = it.a.report_all().await;
            let _ = it.c.run_once().await;
            let _ = it.c.report_all().await;
        }
        let c = it.record_of("c").await;
        let plan = it.c.plan().await.unwrap();
        it.end();
        assert!(c.ready && !c.keeps_its_rows, "{c:?}");
        assert_eq!(plan.topology[0].replica, c.addr, "{plan:?}");
    }
}
