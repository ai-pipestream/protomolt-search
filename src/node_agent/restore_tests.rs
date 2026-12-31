//! A backup loaded into a shard that has a copy already. The copy's log names a
//! record (at least the vector backend's) and the backup's log names none of the
//! copy's, so nothing shows that the copy lacks nothing: it may hold rows that the
//! restore cut. It keeps its files and is no ready copy until an operator gives it
//! up; then it takes the image. On main the image went over it.

use super::closed_tests::over;
use super::empty_start_tests::Pair;
use super::host::node_health;
use super::split::retry_tests::{directory, empty, filled, install_from, ROWS};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_a_shard_loaded_from_a_backup_is_given_up_and_takes_it() {
    let dir = directory("restore-with-a-copy");
    let (_, backup, _other) = filled(dir.join("other")).await;
    let (node, addr, _) = empty(dir.join("source")).await;
    let it = Pair::of(dir, 2, node, addr.clone(), 0).await;
    install_from(&addr, &backup).await;
    it.a.report_all().await.unwrap();
    let refused = it.c.run_once().await.unwrap_err();
    assert!(refused.contains("restored from a backup"), "{refused}");
    assert!(refused.contains("give-up-copy --data-dir="), "{refused}");
    it.c.report_all().await.unwrap();
    let record = it.record_of("c").await;
    assert!(!record.ready, "a copy kept from its image is ready");
    assert!(
        record.keeps_its_rows,
        "the plane is not told why: {record:?}"
    );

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
/// so it takes the image and is a ready copy again without an operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_right_backup_after_a_wrong_one_brings_the_copy_back() {
    let dir = directory("right-after-wrong");
    let (_, wrong, _other) = filled(dir.join("other")).await;
    let (node, addr, _) = filled(dir.join("source")).await;
    let it = Pair::of(dir.clone(), 2, node, addr.clone(), ROWS).await;
    let (_, right, _right) = empty(dir.join("right")).await;
    install_from(&right, &addr).await;
    install_from(&addr, &wrong).await;
    it.a.report_all().await.unwrap();
    let refused = it.c.run_once().await.unwrap_err();
    assert!(refused.contains("give-up-copy"), "{refused}");
    it.c.report_all().await.unwrap();
    assert!(it.record_of("c").await.keeps_its_rows);
    install_from(&addr, &right).await;
    for _ in 0..4 {
        let _ = it.a.report_all().await;
        let _ = it.c.run_once().await;
        let _ = it.c.report_all().await;
    }
    let c = it.record_of("c").await;
    it.end();
    assert!(c.ready && !c.keeps_its_rows, "{c:?}");
}
