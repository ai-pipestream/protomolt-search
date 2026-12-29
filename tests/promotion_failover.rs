//! Promotion of a replica when a primary's lease ends, with real nodes:
//! no write a primary acknowledged is lost to a promotion, across two
//! shards on one node, a chain of failovers, a restarted control plane,
//! a node replaced under the same name, a restarted copy, restarts of the
//! primary with its copy caught up or behind, and a restored backup. A log
//! position names the log it is in by a random identity; positions in two
//! logs are never compared.

mod common;

#[path = "common/dir.rs"]
mod dir;

#[path = "common/ingest.rs"]
mod ingest;

#[path = "promotion_failover/support.rs"]
mod support;

use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

use pipestream_search::control_plane::{ClusterControlService, DurableControlPlane};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::serve_node;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::node_agent::{NodeAgent, ServedShard};
use pipestream_search::pb::{
    ClusterNodeState, CompactShardRequest, ReadWalRequest, RenewNodeLeaseRequest,
};
use support::*;
use tokio::task::JoinHandle;

const LEASE_ENDS: Duration = Duration::from_millis(4_300);

/// Two shards on a, both copied to b. s1 was just compacted on a, so b's
/// copy of it stands in a's old log and cannot take over; b's copy of s0
/// is caught up. a's lease ends while a lives. The promotion of s0 is
/// published at once, so the coordinator's writes go to b, and none is
/// lost when a reports again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_shard_does_not_hold_back_another_promotion() {
    let c = cluster("refused", 2, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 2).await;
    delete(&c.addrs_a[1], 1_000_000..1_000_003).await;
    flush(&c.addrs_a[1]).await;
    let compact = CompactShardRequest::default();
    client(&c.addrs_a[1])
        .await
        .compact_shard(compact)
        .await
        .unwrap();
    flush(&c.addrs_a[1]).await;
    c.a.report_all().await.unwrap();
    b.report_all().await.unwrap();
    beat.stop().await;
    tokio::time::sleep(LEASE_ENDS).await;
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary");
    assert_eq!(role(&plan, "s1", "a"), "primary", "{}", refusals(&plan));
    assert!(refusals(&plan).contains("\"s1\""), "{}", refusals(&plan));
    let b_s0 = b.shard_addr("s0").unwrap();
    assert_eq!(c.route(0), b_s0, "the promotion of s0 is published");
    assert_eq!(c.route(1), c.addrs_a[1]);
    // b's agent takes the lead of s0 before its copy takes writes. Its copy
    // of s1 stands in a's old log and does not follow a in that round, so
    // the round's own result is not the point here; the writes below are.
    let _ = b.run_once().await;
    ingest_documents(&c.route(0), DOCS..DOCS + 20).await;
    flush(&c.route(0)).await;
    // a's calls get through again.
    c.a.register().await.unwrap();
    c.a.report_all().await.unwrap();
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary");
    assert_eq!(c.route(0), b_s0);
    assert_eq!(counts(&b_s0).await.1, (DOCS + 20) as u64);
}

/// Three copies of a compacted shard: a, b and c, all caught up. a's lease
/// ends and b takes over (it wins the tie with c, which goes to the lower
/// node id), then takes ten deletes in its own log. c never
/// followed b: its position stands in a's log at a higher clock of the
/// same generation number. When b is lost too, c is refused by name, and
/// the deletes do not come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_in_the_old_primary_log_is_not_promoted_after_a_second_failover() {
    let c = cluster("chain", 1, 3, 4_000).await;
    delete(&c.addrs_a[0], 0..3).await;
    flush(&c.addrs_a[0]).await;
    let compact = CompactShardRequest::default();
    client(&c.addrs_a[0])
        .await
        .compact_shard(compact)
        .await
        .unwrap();
    flush(&c.addrs_a[0]).await;
    c.a.report_all().await.unwrap();
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    let cc = c.placed_agent("c", 60_000).await;
    c.copies(&cc, 1).await;
    ingest_documents(&c.addrs_a[0], DOCS..DOCS + 10).await;
    flush(&c.addrs_a[0]).await;
    c.a.report_all().await.unwrap();
    for n in [&b, &cc] {
        n.run_once().await.unwrap();
        n.report_all().await.unwrap();
    }
    beat.stop().await;
    c.kill_a();
    tokio::time::sleep(LEASE_ENDS).await;
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary");
    b.report_all().await.unwrap();
    // c's copy came from a, so c does not follow b's log: it needs an image.
    let follow = cc.run_once().await;
    assert!(
        format!("{follow:?}").contains("needs its image"),
        "{follow:?}"
    );
    // b's agent takes the lead before its copy takes the deletes.
    let _ = b.run_once().await;
    let addr_b = b.shard_addr("s0").unwrap();
    delete(&addr_b, 0..10).await;
    flush(&addr_b).await;
    b.report_all().await.unwrap();
    let _ = cc.run_once().await;
    cc.report_all().await.unwrap();
    // b is lost: its last renewal asks for the shortest lease, and it ends.
    let last = RenewNodeLeaseRequest {
        node_id: "b".into(),
        lease_token: b.lease().unwrap().lease_token,
        lease_ms: 1_000,
        ..Default::default()
    };
    let mut control = control_client(&c.control).await;
    control.renew_node_lease(last).await.unwrap();
    let plan = loop {
        let plan = reconcile(&c.control).await;
        let lost = plan.nodes.iter().find(|node| node.node_id == "b").unwrap();
        if lost.state() == ClusterNodeState::Expired {
            break plan;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_ne!(role(&plan, "s0", "c"), "primary");
    let reasons = refusals(&plan);
    assert!(reasons.contains("node \"c\" follows log"), "{reasons}");
    assert!(reasons.contains("not comparable"), "{reasons}");
}

/// The control plane is down longer than a lease while a stays up and
/// takes writes. It starts again from its file and b reaches it first. a
/// still has a lease length to renew in, so b does not replace it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_plane_does_not_replace_a_primary_that_stayed_up() {
    let c = cluster("restart", 1, 2, 2_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 2_000).await;
    let beat_b = Heartbeat::start(&b);
    c.copies(&b, 1).await;
    beat.stop().await;
    beat_b.stop().await;
    ingest_documents(&c.addrs_a[0], DOCS..DOCS + 30).await;
    flush(&c.addrs_a[0]).await;
    tokio::time::sleep(Duration::from_millis(2_300)).await;
    let coordinator = CoordinatorServiceImpl::new(vec![c.addrs_a[0].clone()])
        .with_bm25(
            Some(pipestream_search::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
            Default::default(),
        )
        .with_topology_generation(1)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let copied = c.dir.join("control-restarted.json");
    std::fs::copy(c.dir.join("control.json"), &copied).unwrap();
    let plane = DurableControlPlane::open(copied, policy(2)).unwrap();
    let service = ClusterControlService::new(plane).with_coordinator(coordinator.clone());
    service.publish_current_topology().unwrap();
    let control = serve_control(service).await;
    b.stop();
    let config = agent_config("b", c.dir.join("b-data"), &control, "http://b:1", 60_000);
    let b2 = NodeAgent::new(config, Vec::new());
    b2.report_disk(DISK.0, DISK.1);
    b2.register().await.unwrap();
    b2.open_placed().await.unwrap();
    b2.report_all().await.unwrap();
    let range = Some((0, u64::MAX));
    let served = ServedShard::configured("s0", c.nodes_a[0].clone(), c.addrs_a[0].clone(), range);
    let config = agent_config("a", c.dir.join("a-data"), &control, &c.addrs_a[0], 60_000);
    let a2 = NodeAgent::new(config, vec![served]);
    a2.report_disk(DISK.0, DISK.1);
    a2.register().await.unwrap();
    a2.report_all().await.unwrap();
    let plan = reconcile(&control).await;
    assert_eq!(role(&plan, "s0", "a"), "primary", "{}", refusals(&plan));
    let route = coordinator.current_topology_routes()[0].addr.clone();
    assert_eq!(route, c.addrs_a[0]);
    assert_eq!(counts(&route).await.1, (DOCS + 30) as u64);
}

/// Node a's disk is replaced and it comes back under the same name and
/// address with a fresh shard, the plane's primary of s0. Its new log counts from the
/// start, like the old one, and it takes acknowledged writes until its
/// clock passes the one b's copy reached in the old log. When a's lease
/// ends, b's position names the old log: b is refused, and the writes a
/// took are not given up to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_replaced_under_the_same_name_starts_a_log_no_copy_stands_in() {
    let c = cluster("replaced", 1, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    let plan = reconcile(&c.control).await;
    let b_record = plan.replicas.iter().find(|r| r.node_id == "b").unwrap();
    let b_clock = b_record.log_position.as_ref().unwrap().clock;
    beat.stop().await;
    c.kill_a();
    let node = NodeServiceImpl::open(shard_config(c.dir.join("a-new/shard")), None).unwrap();
    let addr = c.addrs_a[0].clone();
    let _server = serve_node_at(node.clone(), &addr).await;
    configure(&addr).await;
    // Fewer rows than b holds, every row a record, then single deletes,
    // each a record of its own, until the new log's clock passes the one
    // b reached.
    let written = DOCS * 3 / 4;
    ingest_documents(&addr, 0..written).await;
    add_vectors(&addr, written).await;
    let mut deleted = 0;
    while health(&addr).await.wal_high_watermark < b_clock {
        delete(&addr, deleted..deleted + 1).await;
        deleted += 1;
    }
    flush(&addr).await;
    assert!(deleted < written as u64, "b reached clock {b_clock}");
    let served = ServedShard::configured("s0", node, addr.clone(), Some((0, u64::MAX)));
    let config = agent_config("a", c.dir.join("a-new-data"), &c.control, &addr, 4_000);
    let a = NodeAgent::new(config, vec![served]);
    a.report_disk(DISK.0, DISK.1);
    a.register().await.unwrap();
    a.report_all().await.unwrap();
    tokio::time::sleep(LEASE_ENDS).await;
    b.renew().await.unwrap();
    let plan = reconcile(&c.control).await;
    assert_ne!(role(&plan, "s0", "b"), "primary");
    assert!(
        refusals(&plan).contains("not comparable"),
        "{}",
        refusals(&plan)
    );
    assert_eq!(counts(&addr).await.2, written as u64 - deleted);
}

/// A copy whose agent restarts keeps its place in the primary's log: the
/// identity is in its cursor on disk, and the primary's identity survives
/// the primary's own restart. After catching up again it takes over with
/// every write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_copy_keeps_its_place_and_takes_over_with_every_write() {
    let c = cluster("restarted-copy", 1, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    b.stop();
    let b = c.placed_agent("b", 60_000).await;
    ingest_documents(&c.addrs_a[0], DOCS..DOCS + 10).await;
    flush(&c.addrs_a[0]).await;
    c.a.report_all().await.unwrap();
    b.run_once().await.unwrap();
    b.report_all().await.unwrap();
    let plan = reconcile(&c.control).await;
    let log = health(&c.addrs_a[0]).await.wal_log_id;
    let b_record = plan.replicas.iter().find(|r| r.node_id == "b").unwrap();
    assert_eq!(b_record.log_position.as_ref().unwrap().log_id, log);
    beat.stop().await;
    c.kill_a();
    tokio::time::sleep(LEASE_ENDS).await;
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary", "{}", refusals(&plan));
    assert_eq!(
        counts(&b.shard_addr("s0").unwrap()).await.1,
        (DOCS + 10) as u64
    );
}

/// A node keeps its log's identity across a restart and refuses a reader
/// of another log; a compaction starts a log of a new identity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_keeps_its_identity_until_a_compaction_replaces_it() {
    let dir = dir::tempdir("log-identity");
    let path = dir.join("shard");
    let node = NodeServiceImpl::open(shard_config(path.clone()), None).unwrap();
    let (addr, server) = serve_node(node).await;
    configure(&addr).await;
    ingest_documents(&addr, 0..4).await;
    flush(&addr).await;
    let first = health(&addr).await.wal_log_id;
    assert_eq!(first.len(), 32);
    server.abort();
    let _ = server.await;
    let node = NodeServiceImpl::open(shard_config(path), None).unwrap();
    let (addr, _server) = serve_node(node).await;
    assert_eq!(health(&addr).await.wal_log_id, first);
    // A reader that follows another log is refused, whatever its numbers.
    let read = ReadWalRequest {
        generation: health(&addr).await.wal_generation,
        after_clock: 0,
        log_id: "another-log".into(),
    };
    let refused = client(&addr)
        .await
        .read_wal(read)
        .await
        .expect_err("another log");
    assert!(
        refused.message().contains("WAL log mismatch"),
        "{}",
        refused.message()
    );
    delete(&addr, 0..1).await;
    flush(&addr).await;
    let compact = CompactShardRequest::default();
    client(&addr).await.compact_shard(compact).await.unwrap();
    flush(&addr).await;
    assert_ne!(health(&addr).await.wal_log_id, first);
}

/// A copy that has every row but not the deletes the primary took after
/// its last catch-up stands at a lower clock of the same log: it is not
/// promoted, and the deletes stay deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_behind_by_deletes_is_not_promoted() {
    let c = cluster("behind", 1, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    delete(&c.addrs_a[0], 0..5).await;
    flush(&c.addrs_a[0]).await;
    c.a.report_all().await.unwrap();
    beat.stop().await;
    c.kill_a();
    tokio::time::sleep(LEASE_ENDS).await;
    let plan = reconcile(&c.control).await;
    assert_ne!(role(&plan, "s0", "b"), "primary");
    assert!(
        refusals(&plan).contains("records behind"),
        "{}",
        refusals(&plan)
    );
}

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
    c.kill_a();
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
    c.kill_a();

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
        refusals(&plan).contains("follows log"),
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
    c.kill_a();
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
    c.kill_a();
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
        server.abort();
        drop(a);
        (a, server, beat_a) = reopened_a(&c, &folder).await;
        if round == 1 {
            // A restart with no write in between keeps the identity.
            assert_eq!(health(&addr).await.wal_log_id, ids[ids.len() - 1]);
            beat_a.stop().await;
            server.abort();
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

/// a compacts the shard, whose log is numbered anew then. b gets the new image
/// and reads five more rows that a acknowledges; c, which has all from before,
/// still waits for its image. a is lost before it reports those rows. Both
/// copies have all that a reported last, and only b has the five rows: it has
/// to take over, although c stands at a higher clock of the log before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_copy_with_the_rows_since_a_compaction_takes_over() {
    let c = cluster("since-compaction", 1, 3, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c.placed_agent("b", 60_000).await;
    c.copies(&b, 1).await;
    let cc = c.placed_agent("c", 60_000).await;
    c.copies(&cc, 1).await;
    let addr = &c.addrs_a[0];
    delete(addr, 0..10).await;
    flush(addr).await;
    c.a.report_all().await.unwrap();
    for n in [&b, &cc] {
        n.run_once().await.unwrap();
        n.report_all().await.unwrap();
    }
    let compact = CompactShardRequest::default();
    client(addr).await.compact_shard(compact).await.unwrap();
    c.a.report_all().await.unwrap();
    c.copies(&b, 2).await;
    ingest_documents(addr, DOCS..DOCS + 5).await;
    flush(addr).await;
    let _ = b.run_once().await;
    b.report_all().await.unwrap();
    cc.report_all().await.unwrap();
    let live = (DOCS - 10 + 5) as u64;
    assert_eq!(counts(&b.shard_addr("s0").unwrap()).await.2, live);

    beat.stop().await;
    c.kill_a();
    tokio::time::sleep(LEASE_ENDS).await;
    let plan = reconcile(&c.control).await;
    let positions: Vec<_> = (plan.replicas.iter())
        .map(|it| {
            (
                &it.node_id,
                it.rows,
                it.log_position.as_ref().map(|at| at.clock),
            )
        })
        .collect();
    let route = c.route(0);
    assert_eq!(
        (role(&plan, "s0", "b"), counts(&route).await.2),
        ("primary", live),
        "{positions:?} {}",
        refusals(&plan)
    );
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
    c.kill_a();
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
