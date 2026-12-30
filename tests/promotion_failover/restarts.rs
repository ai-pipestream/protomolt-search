//! Restarts of the primary: its copy follows it across them, catches up across
//! one, takes over with all its writes, and is not promoted from a log that a
//! restored backup numbers anew or with a note read for another log.

use super::*;

/// Node a again at its address, serving the shard in `folder`, registered and
/// renewing its lease until the heartbeat is stopped. The tests stop the old
/// heartbeat just before the restart, so a's lease runs through it: without
/// that, a slow host could let it end, and the plane rightly promote b.
async fn reopened_a(c: &Cluster, folder: &Path) -> (NodeAgent, JoinHandle<()>, Heartbeat) {
    let node = NodeServiceImpl::open(shard_config(folder.join("shard")), None).unwrap();
    let addr = c.addrs_a[0].clone();
    let server = serve_node_at(node.clone(), &addr).await;
    let served = ServedShard::configured("s0", node, addr.clone(), Some((0, u64::MAX)));
    let config = agent_config("a", c.dir.join("a-data"), &c.control, &addr, 4_000);
    let a = NodeAgent::new(config, vec![served]);
    a.report_disk(DISK.0, DISK.1);
    a.register().await.unwrap();
    let beat = Heartbeat::start(&a);
    (a, server, beat)
}

/// A primary that restarts and goes on taking writes keeps its copies:
/// they follow it without being copied again and can take over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_follows_its_primary_over_a_restart() {
    let c = cluster("restarted", 1, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    beat.stop().await;
    c.kill_a().await;
    let (a, server, beat_a) = reopened_a(&c, &c.dir.join("a0")).await;
    let addr = c.addrs_a[0].clone();
    ingest_documents(&addr, DOCS..DOCS + 10).await;
    flush(&addr).await;
    a.report_all().await.unwrap();
    b.run_once().await.unwrap();
    b.report_all().await.unwrap();
    beat_a.stop().await;
    server.abort();
    tokio::time::sleep(LEASE_ENDS).await;
    b.renew().await.unwrap();
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary", "{}", refusals(&plan));
    let copy = b.shard_addr("s0").unwrap();
    assert_eq!(counts(&copy).await.1, (DOCS + 10) as u64);
}

/// A primary put back from a backup and written to counts its new records
/// from the clock of the backup. A copy that had caught up before is as far
/// by number without holding them: it is not promoted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_of_the_log_before_a_restored_backup_is_not_promoted() {
    let c = cluster("restored", 1, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    let backup = c.dir.join("backup");
    copy_folder(&c.dir.join("a0"), &backup);
    ingest_documents(&c.addrs_a[0], DOCS..DOCS + 10).await;
    flush(&c.addrs_a[0]).await;
    b.run_once().await.unwrap();
    b.report_all().await.unwrap();
    let before = health(&c.addrs_a[0]).await;
    beat.stop().await;
    c.kill_a().await;

    let (a, server, beat_a) = reopened_a(&c, &backup).await;
    let addr = c.addrs_a[0].clone();
    ingest_documents(&addr, DOCS + 20..DOCS + 30).await;
    flush(&addr).await;
    let after = health(&addr).await;
    assert_eq!(after.wal_high_watermark, before.wal_high_watermark);
    assert_ne!(after.wal_log_id, before.wal_log_id);
    a.report_all().await.unwrap();
    let follow = b.run_once().await;
    assert!(
        format!("{follow:?}").contains("numbers other records"),
        "{follow:?}"
    );
    b.report_all().await.unwrap();
    beat_a.stop().await;
    server.abort();
    tokio::time::sleep(LEASE_ENDS).await;
    b.renew().await.unwrap();
    let plan = reconcile(&c.control).await;
    assert_ne!(role(&plan, "s0", "b"), "primary");
    assert!(
        refusals(&plan).contains("does not place"),
        "{}",
        refusals(&plan)
    );
}

/// b stands behind a when a restarts: a's records before the restart and
/// after it are one log, and b takes both in one catch-up, then takes over
/// with all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_behind_at_a_restart_catches_up_across_it() {
    let c = cluster("behind-restart", 1, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    ingest_documents(&c.addrs_a[0], DOCS..DOCS + 10).await;
    flush(&c.addrs_a[0]).await;
    let before = health(&c.addrs_a[0]).await;
    beat.stop().await;
    c.kill_a().await;
    let (a, server, beat_a) = reopened_a(&c, &c.dir.join("a0")).await;
    let addr = c.addrs_a[0].clone();
    assert_eq!(health(&addr).await.wal_log_id, before.wal_log_id);
    ingest_documents(&addr, DOCS + 10..DOCS + 20).await;
    flush(&addr).await;
    assert_ne!(health(&addr).await.wal_log_id, before.wal_log_id);
    a.report_all().await.unwrap();
    b.run_once().await.unwrap();
    b.report_all().await.unwrap();
    let copy = b.shard_addr("s0").unwrap();
    assert_eq!(counts(&copy).await, counts(&addr).await);
    beat_a.stop().await;
    server.abort();
    tokio::time::sleep(LEASE_ENDS).await;
    b.renew().await.unwrap();
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary", "{}", refusals(&plan));
    assert_eq!(counts(&copy).await.1, (DOCS + 20) as u64);
}

/// a restarts twice, the first time with writes after it and the second
/// time with writes and with none before a third open. b follows every
/// step and holds every record when a is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_follows_its_primary_over_restarts_in_a_row() {
    let c = cluster("restarts", 1, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    let addr = c.addrs_a[0].clone();
    let folder = c.dir.join("a0");
    let mut ids = vec![health(&addr).await.wal_log_id];
    beat.stop().await;
    c.kill_a().await;
    let mut docs = DOCS;
    let (mut a, mut server, mut beat_a) = reopened_a(&c, &folder).await;
    for round in 0..2 {
        ingest_documents(&addr, docs..docs + 5).await;
        docs += 5;
        flush(&addr).await;
        ids.push(health(&addr).await.wal_log_id);
        a.report_all().await.unwrap();
        b.run_once().await.unwrap();
        b.report_all().await.unwrap();
        beat_a.stop().await;
        stop(&server.abort_handle()).await;
        drop(a);
        (a, server, beat_a) = reopened_a(&c, &folder).await;
        if round == 1 {
            // A restart with no write in between keeps the identity.
            assert_eq!(health(&addr).await.wal_log_id, ids[ids.len() - 1]);
            beat_a.stop().await;
            stop(&server.abort_handle()).await;
            drop(a);
            (a, server, beat_a) = reopened_a(&c, &folder).await;
        }
    }
    ingest_documents(&addr, docs..docs + 5).await;
    docs += 5;
    flush(&addr).await;
    ids.push(health(&addr).await.wal_log_id);
    let distinct: std::collections::BTreeSet<&String> = ids[1..].iter().collect();
    assert_eq!(
        distinct.len(),
        3,
        "one new identity per open that took a write"
    );
    a.report_all().await.unwrap();
    b.run_once().await.unwrap();
    b.report_all().await.unwrap();
    let copy = b.shard_addr("s0").unwrap();
    assert_eq!(counts(&copy).await, counts(&addr).await);
    beat_a.stop().await;
    server.abort();
    tokio::time::sleep(LEASE_ENDS).await;
    b.renew().await.unwrap();
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary", "{}", refusals(&plan));
    assert_eq!(counts(&copy).await.1, docs as u64);
}

/// a was compacted, so b's copy carries a's note on where its log came from. a
/// restarts and takes a write, which renames its log. b reads that log and a
/// dies before b asks how the renamed log came about: b reports the new name
/// with no note, and takes the note once a answers again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renamed_log_carries_no_note_until_its_source_states_one() {
    let c = cluster("renamed-note", 1, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    let addr = c.addrs_a[0].clone();
    delete(&addr, 0..2).await;
    flush(&addr).await;
    client(&addr)
        .await
        .compact_shard(CompactShardRequest::default())
        .await
        .unwrap();
    c.a.report_all().await.unwrap();
    c.copies(&b, 1).await;
    b.run_once().await.unwrap();
    b.report_all().await.unwrap();
    let note_of = |plan: &pipestream_search::pb::ClusterPlan, node_id: &str| {
        let copy = plan.replicas.iter().find(|it| it.node_id == node_id);
        copy.unwrap().log_position.clone().unwrap()
    };
    let plan = reconcile(&c.control).await;
    let before = note_of(&plan, "b");
    assert!(before.made_from.is_some(), "{before:?}");

    beat.stop().await;
    c.kill_a().await;
    let node = NodeServiceImpl::open(shard_config(c.dir.join("a0").join("shard")), None).unwrap();
    let dying = DiesAfterARead::default();
    let server = serve_node_dying_after_a_read(node.clone(), &addr, dying.clone()).await;
    let served = ServedShard::configured("s0", node, addr.clone(), Some((0, u64::MAX)));
    let config = agent_config("a", c.dir.join("a-data"), &c.control, &addr, 4_000);
    let a = NodeAgent::new(config, vec![served]);
    a.report_disk(DISK.0, DISK.1);
    a.register().await.unwrap();
    let beat_a = Heartbeat::start(&a);
    ingest_documents(&addr, DOCS..DOCS + 5).await;
    flush(&addr).await;
    let renamed = health(&addr).await.wal_log_id;
    assert_ne!(renamed, before.log_id);
    a.report_all().await.unwrap();

    dying.armed.store(true, Ordering::SeqCst);
    let follow = b.run_once().await;
    assert!(follow.is_err(), "{follow:?}");
    b.report_all().await.unwrap();
    let plan = reconcile(&c.control).await;
    let after = note_of(&plan, "b");
    assert_eq!(after.log_id, renamed);
    assert_eq!(after.made_from, None, "a note read for another name");

    beat_a.stop().await;
    server.abort();
}
