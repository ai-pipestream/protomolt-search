//! What an operator can do for a configured shard whose files are lost, and what happens
//! when the control plane lacks its records as well.

use tonic::{Code, Status};

use super::closed_tests::over;
use super::empty_start_tests::{assert_closed, configured, writes_to, Pair};
use super::lifecycle_tests::channel_to;
use super::moves_tests::lose;
use super::split::retry_tests::{add_rows, agent_with, filled, shard_config, ROWS};
use super::{wait_for_the_plan, NodeAgent};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::node::NodeServiceImpl;
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    ClusterPlan, ExportSnapshotRequest, FlushRequest, ForcePromoteReplicaRequest,
    InstallSnapshotFromRequest, ReconcileClusterRequest, ShardReplicaRole,
};

/// Rounds of both nodes, as they come in a cluster that goes on.
async fn rounds(it: &Pair, a: &NodeAgent) {
    for _ in 0..3 {
        let _ = a.renew().await;
        let _ = it.c.renew().await;
        let _ = a.report_all().await;
        let _ = a.run_once().await;
        let _ = it.c.run_once().await;
        let _ = it.c.report_all().await;
    }
}

/// What the shard at `addr` has now, written to a directory.
pub(super) async fn backup_of(it: &Pair, addr: &str, name: &str) -> Source {
    let directory = it.dir.join(name).display().to_string();
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    let request = ExportSnapshotRequest {
        directory: directory.clone(),
    };
    client.export_snapshot(request).await.unwrap();
    Source::Directory(directory)
}

pub(super) async fn install(
    a: &NodeAgent,
    source: Source,
    accept_record_loss: bool,
) -> Result<(), Status> {
    let addr = a.shard_addr("s0").unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let request = InstallSnapshotFromRequest {
        source: Some(source),
        accept_record_loss,
        ..Default::default()
    };
    client.install_snapshot_from(request).await.map(drop)
}

pub(super) async fn add_a_row(a: &NodeAgent, row: &str) {
    let addr = a.shard_addr("s0").unwrap();
    add_rows(&addr, &[row.to_string()]).await.unwrap();
}

async fn assert_open(it: &Pair, a: &NodeAgent, rows: u64) {
    rounds(it, a).await;
    let record = it.record_of("a").await;
    assert!(record.ready && record.closed.is_empty(), "{record:?}");
    assert_eq!(record.rows, rows);
}

async fn assert_refused(a: &NodeAgent, source: Source, accept_record_loss: bool, why: &str) {
    let refused = install(a, source, accept_record_loss).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(refused.message().contains(why), "{refused}");
    assert_closed(a).await;
}

/// The node of the shard runs, so the shard knows that it leads. It has no rows of
/// clients, and only an image brings its own back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_primary_takes_the_image_of_its_copy() {
    let it = Pair::new("lost-from-the-copy", 2).await;
    let again = it.starts_again("empty").await;
    rounds(&it, &again).await;
    assert_closed(&again).await;
    let copy = Source::PeerAddr(it.c.shard_addr("s0").unwrap());
    install(&again, copy.clone(), false).await.unwrap();
    // Nothing was given up. If this disk is lost as well, the shard is closed again.
    assert!(!again.is_given_up("s0"));
    assert_open(&it, &again, ROWS).await;
    assert_eq!(it.rows_of_c().await, ROWS);
    add_a_row(&again, "of a client").await;
    // It is open and leads.
    let refused = install(&again, copy, true).await.unwrap_err();
    assert!(
        refused.message().contains("this copy is the primary"),
        "{refused}"
    );
    it.end();
}

/// Its only copy is lost, and there is a backup with everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_opens_the_only_copy_again() {
    let it = Pair::new("lost-the-only-one", 1).await;
    let backup = backup_of(&it, &it.a.shard_addr("s0").unwrap(), "backup").await;
    it.a.report_all().await.unwrap();
    let again = it.starts_again("empty").await;
    rounds(&it, &again).await;
    assert_closed(&again).await;
    install(&again, backup, false).await.unwrap();
    assert_open(&it, &again, ROWS).await;
    add_a_row(&again, "of a client").await;
    it.end();
}

/// A backup is older than the last row most of the time. The shard says what is missing,
/// and the operator decides about it, unless another node still has it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_older_backup_opens_a_shard_only_when_the_operator_gives_the_rest_up() {
    for copies in [1, 2] {
        let it = Pair::new(&format!("lost-older-{copies}"), copies).await;
        let addr = it.a.shard_addr("s0").unwrap();
        let backup = backup_of(&it, &addr, "backup").await;
        add_rows(&addr, &["after the backup".into()]).await.unwrap();
        let (_, other, _server) = filled(it.dir.join("other")).await;
        let other = backup_of(&it, &other, "backup of another").await;
        rounds(&it, &it.a).await;
        assert_eq!(it.record_of("a").await.rows, ROWS + 1);
        let again = it.starts_again("empty").await;
        rounds(&it, &again).await;
        assert_closed(&again).await;
        assert_refused(&again, backup.clone(), false, "it ends at record").await;
        let unknown = "a log that the control plane does not know";
        assert_refused(&again, other, false, unknown).await;
        if copies > 1 {
            let why = "Node \"c\" has a copy";
            assert_refused(&again, backup, true, why).await;
            assert_eq!(it.rows_of_c().await, ROWS + 1);
        } else {
            install(&again, backup, true).await.unwrap();
            assert_open(&it, &again, ROWS).await;
        }
        it.end();
    }
}

/// The operator gave the rows up, and finds a backup later. The empty shard is open by
/// then and takes no image. Without its files it is closed again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_that_turns_up_after_the_shard_was_given_up_still_helps() {
    let it = Pair::new("lost-given-up", 1).await;
    let backup = backup_of(&it, &it.a.shard_addr("s0").unwrap(), "backup").await;
    let again = it.starts_again("empty").await;
    rounds(&it, &again).await;
    super::give_up_copy(&again.inner.config.data_dir, "", "s0").unwrap();
    assert_open(&it, &again, 0).await;
    let refused = install(&again, backup.clone(), true).await.unwrap_err();
    assert!(
        refused.message().contains("this copy is the primary"),
        "{refused}"
    );
    let again = it.starts_again("empty again").await;
    rounds(&it, &again).await;
    assert_closed(&again).await;
    install(&again, backup, true).await.unwrap();
    assert_open(&it, &again, ROWS).await;
    it.end();
}

/// A plane of its own for the nodes of `it`, without any records.
async fn new_plane(it: &Pair) -> (crate::http2::Channel, DurableControlPlane) {
    let (plane, clock) = empty_plane(u64::MAX);
    connect(&it.c, &plane);
    (plane, clock)
}

pub(super) fn connect(agent: &NodeAgent, plane: &crate::http2::Channel) {
    *agent.inner.control.lock().unwrap() = Some(ClusterControlClient::new(plane.clone()));
}

/// A plane without any records, which splits a shard that has more than `split_rows`.
pub(super) fn empty_plane(split_rows: u64) -> (crate::http2::Channel, DurableControlPlane) {
    let clock = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        split_rows,
        compact_segments: u32::MAX,
        merge_rows: 0,
        ..Default::default()
    })
    .with_a_still_clock();
    let plane = channel_to(ClusterControlService::new(clock.clone()).into_server(1 << 20));
    (plane, clock)
}

pub(super) async fn plan_of(plane: &crate::http2::Channel) -> ClusterPlan {
    let mut control = ClusterControlClient::new(plane.clone());
    let request = ReconcileClusterRequest::default();
    control
        .reconcile_cluster(request)
        .await
        .unwrap()
        .into_inner()
}

pub(super) async fn force(plane: &crate::http2::Channel, node_id: &str) {
    let request = ForcePromoteReplicaRequest {
        shard_id: "s0".into(),
        node_id: node_id.into(),
        accept_record_loss: true,
        ..Default::default()
    };
    let mut control = ClusterControlClient::new(plane.clone());
    control.force_promote_replica(request).await.unwrap();
}

/// The control service was on the lost machine, too. Whoever reports first: the empty
/// shard does not stand for the one that the other node has rows of.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_shard_gives_way_to_a_copy_that_a_new_plane_hears_of_later() {
    for (is_first, row) in [(true, None), (true, Some("of a client")), (false, None)] {
        let it = Pair::new(&format!("lost-plane-{is_first}-{}", row.is_some()), 2).await;
        let (plane, _clock) = new_plane(&it).await;
        let config = shard_config(Some(it.dir.join("empty")));
        let node = NodeServiceImpl::open(config, None).unwrap();
        wait_for_the_plan("s0", Some((0, u64::MAX)), &node);
        let (addr, _server) = crate::harness::serve_node(node.clone()).await;
        let again = configured(it.dir.join("a"), &plane, node, addr);
        if is_first {
            again.register().await.unwrap();
            again.report_all().await.unwrap();
        }
        // The copy is slow to report, and until then this is a new shard.
        if let Some(row) = row {
            writes_to(&again, row).await.unwrap();
        }
        it.c.register().await.unwrap();
        it.c.report_all().await.unwrap();
        again.register().await.unwrap();
        rounds(&it, &again).await;
        assert_closed(&again).await;
        assert_eq!(it.rows_of_c().await, ROWS);
        let plan = plan_of(&plane).await;
        let mut said = plan.refused_actions.iter().map(|it| &it.reason);
        assert!(
            said.any(|it| it.contains("ForcePromoteReplica")),
            "{plan:?}"
        );
        if row.is_some() {
            // No image goes over what a client has written, not even a whole one.
            let whole = Source::PeerAddr(it.c.shard_addr("s0").unwrap());
            assert_refused(&again, whole, true, "this copy is the primary").await;
        }
        // The operator says which one counts.
        force(&plane, "c").await;
        rounds(&it, &again).await;
        assert_eq!(it.record_of("c").await.role(), ShardReplicaRole::Primary);
        assert_eq!(it.rows_of_c().await, ROWS);
        assert_closed(&again).await;
        it.end();
    }
}

/// `c` led for a while, then a forced promotion of `a` gave up what `c` took. `c` states the
/// tip of its own log, but it does not take over, and the empty shard does not go on while
/// `c` has rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_is_given_up_stays_closed_beside_a_copy_that_led() {
    let it = Pair::new("lost-beside-one-that-led", 2).await;
    lose(&it.clock, &it.a, &[&it.c]).await;
    it.c.run_once().await.unwrap();
    assert_eq!(it.record_of("c").await.role(), ShardReplicaRole::Primary);
    add_a_row(&it.c, "while c led").await;
    it.c.report_all().await.unwrap();
    it.a.register().await.unwrap();
    it.a.report_all().await.unwrap();
    lose(&it.clock, &it.c, &[&it.a]).await;
    force(&it.plane, "a").await;
    it.c.register().await.unwrap();
    it.c.report_all().await.unwrap();
    let c = it.record_of("c").await;
    assert_eq!(c.role(), ShardReplicaRole::Replica);
    assert!(c.log_position.is_some(), "{c:?}");
    let again = it.starts_again("empty").await;
    rounds(&it, &again).await;
    assert_closed(&again).await;
    super::give_up_copy(&again.inner.config.data_dir, "", "s0").unwrap();
    rounds(&it, &again).await;
    assert_closed(&again).await;
    assert_eq!(it.rows_of_c().await, ROWS + 1);
    it.end();
}

/// The plane was set back to a state from before an operator gave the first shard up. It
/// takes the one that is there for a shard without its rows, and the operator says once
/// more that it counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_stays_closed_beside_an_older_state_until_it_is_said_again() {
    let it = Pair::new("lost-older-state", 1).await;
    let (older, _clock) = new_plane(&it).await;
    connect(&it.a, &older);
    it.a.register().await.unwrap();
    it.a.report_all().await.unwrap();
    let again = it.starts_again("empty").await;
    super::give_up_copy(&again.inner.config.data_dir, "", "s0").unwrap();
    for _ in 0..3 {
        again.report_all().await.unwrap();
    }
    writes_to(&again, "of the new shard").await.unwrap();
    connect(&again, &older);
    again.register().await.unwrap();
    rounds(&it, &again).await;
    let shard = again.served("s0").unwrap();
    let why = shard.node.closed_for().unwrap();
    assert!(
        why.contains("has 1 rows") && why.contains("give-up-copy"),
        "{why}"
    );
    super::give_up_copy(&again.inner.config.data_dir, "", "s0").unwrap();
    assert_open(&it, &again, 1).await;
    add_a_row(&again, "one more").await;
    it.end();
}

/// The node `c` on a new machine: its disk is empty, and the plane is the same.
async fn c_starts_again(it: &mut Pair) {
    let c = agent_with(&it.dir.join("c again"), "c", "http://plane", Vec::new());
    it.c = over(it.plane.clone(), c.inner.config.clone());
    it.c.register().await.unwrap();
}

/// Both machines are lost. New ones have their names, and an operator gives both copies
/// up: the shard goes on with a backup that lacks the last row, or as an empty one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_of_which_every_copy_is_lost_goes_on_once_they_are_given_up() {
    for has_backup in [true, false] {
        let mut it = Pair::new(&format!("lost-everywhere-{has_backup}"), 2).await;
        let addr = it.a.shard_addr("s0").unwrap();
        let backup = backup_of(&it, &addr, "backup").await;
        add_a_row(&it.a, "after the backup").await;
        rounds(&it, &it.a).await;
        c_starts_again(&mut it).await;
        let again = it.starts_again("empty").await;
        rounds(&it, &again).await;
        // Nobody has said yet that the copy of `c` is lost.
        assert_refused(&again, backup.clone(), true, "run give-up-copy").await;
        super::give_up_copy(&it.c.inner.config.data_dir, "", "s0").unwrap();
        rounds(&it, &again).await;
        let c = it.record_of("c").await;
        assert!(c.removed && c.given_up && c.closed.is_empty(), "{c:?}");
        assert_closed(&again).await;
        let rows = match has_backup {
            true => {
                install(&again, backup, true).await.unwrap();
                ROWS
            }
            false => {
                super::give_up_copy(&again.inner.config.data_dir, "", "s0").unwrap();
                0
            }
        };
        assert_open(&it, &again, rows).await;
        add_a_row(&again, "of a client").await;
        it.end();
    }
}
