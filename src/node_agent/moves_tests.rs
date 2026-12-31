//! A shard that moves to another node while clients write to it.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::http2::Channel;

use super::closed_tests::over;
use super::files::is_absent;
use super::host::node_health;
use super::lifecycle_tests::{channel_to, ScriptedPlane};
use super::moves::{record_of_move, MOVES};
use super::split::retry_tests::{add_rows, agent_with, directory, fill, filled, ROWS};
use super::{NodeAgent, PlacedShard};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    ClusterNode, ClusterNodeState, ClusterPlan, DrainNodeRequest, FlushRequest,
    GetClusterPlanRequest, GetDocumentsRequest, PlacementAction, PlacementActionKind,
    ReconcileClusterRequest, ShardReplicaRole,
};
use crate::replication::{is_behind, ReplicaCursor};

/// Where a client writes to.
#[derive(Clone, Copy)]
pub(super) enum Writes {
    /// All the time, where the published route leads.
    AsRouted,
    /// To `a`, when that is about to remove its copy: the client has the first
    /// routes.
    ToTheOldNode,
}

/// The shard `s0` of `a`, which is to be emptied, and `c`, which is to have it.
pub(super) struct Move {
    dir: PathBuf,
    pub(super) plane: Channel,
    pub(super) record_of_the_plane: DurableControlPlane,
    pub(super) a: NodeAgent,
    pub(super) old_addr: String,
    pub(super) c: NodeAgent,
    writes: Writes,
    /// How many rows the client has tried to write.
    pub(super) tried: Mutex<u64>,
    /// The texts of the rows that a shard took.
    pub(super) taken: Mutex<Vec<String>>,
}

impl Move {
    pub(super) async fn begun(tag: &str, writes: Writes) -> Arc<Self> {
        let it = Self::to_come(tag, writes, 1).await;
        it.empty_a().await;
        it
    }

    /// `a` is not to be emptied yet, and the shard is to have so many copies.
    pub(super) async fn to_come(tag: &str, writes: Writes, copies: usize) -> Arc<Self> {
        let it = Self::before_c(tag, writes, copies, None).await;
        it.c.register().await.unwrap();
        it
    }

    /// Two copies are wanted, and there is only the node `a`.
    pub(super) async fn alone(tag: &str) -> Arc<Self> {
        let it = Self::before_c(tag, Writes::AsRouted, 2, None).await;
        it.c.set_before_complete(None);
        it
    }

    /// As [`Self::begun`], and the worker of each node looks so often.
    pub(super) async fn with_ticks_of(tag: &str, reconcile_ms: u64) -> Arc<Self> {
        let ticks = Some(reconcile_ms);
        let it = Self::before_c(tag, Writes::ToTheOldNode, 1, ticks).await;
        it.c.register().await.unwrap();
        it.empty_a().await;
        it
    }

    async fn before_c(
        tag: &str,
        writes: Writes,
        copies: usize,
        reconcile_ms: Option<u64>,
    ) -> Arc<Self> {
        let dir = directory(tag);
        let plane = DurableControlPlane::in_memory(ControlPolicy {
            replication_factor: copies,
            split_rows: u64::MAX,
            compact_segments: u32::MAX,
            merge_rows: 0,
            ..Default::default()
        })
        .with_a_still_clock();
        let record_of_the_plane = plane.clone();
        let plane = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
        let [a, c] = ["a", "c"].map(|node_id| {
            let agent = agent_with(&dir.join(node_id), node_id, "http://plane", Vec::new());
            let mut config = agent.inner.config.clone();
            config.reconcile_ms = reconcile_ms.unwrap_or(config.reconcile_ms);
            over(plane.clone(), config)
        });
        let placed = PlacedShard {
            shard_id: "s0".into(),
            hash_hi: u64::MAX,
            slot_limit: Some(1 << 20),
            ready: true,
            leads: true,
            open: true,
            ..Default::default()
        };
        let old_addr = a.serve_placed(placed).await.unwrap();
        a.takes_writes_for(&["s0"]);
        fill(&old_addr).await;
        a.register().await.unwrap();
        assert_eq!(a.report_all().await, Ok(1));
        // A plane without a primary on record takes a placed copy for a replica.
        on_record_as_primary(&mut ClusterControlClient::new(plane.clone()), "s0", "a").await;
        assert_eq!(a.report_all().await, Ok(1));
        a.renew().await.unwrap();
        let it = Arc::new(Self {
            dir,
            plane,
            record_of_the_plane,
            a,
            old_addr,
            c,
            writes,
            tried: Mutex::default(),
            taken: Mutex::default(),
        });
        let writer = Arc::downgrade(&it);
        it.c.set_before_complete(Some(Arc::new(move || {
            let it = writer.upgrade().unwrap();
            Box::pin(async move { it.write().await })
        })));
        it
    }

    pub(super) fn control(&self) -> ClusterControlClient<Channel> {
        ClusterControlClient::new(self.plane.clone())
    }

    /// `a` is to be emptied. That ends when it registers again.
    pub(super) async fn empty_a(&self) {
        self.empty(&self.a).await;
    }

    pub(super) async fn empty(&self, agent: &NodeAgent) {
        let mut control = self.control();
        let emptied = DrainNodeRequest {
            node_id: agent.inner.config.node_id.clone(),
            lease_token: agent.lease().unwrap().lease_token,
            collection: String::new(),
        };
        control.drain_node(emptied).await.unwrap();
    }

    /// The plane has `a` back, which is still to be emptied.
    async fn a_is_back(&self) {
        self.a.register().await.unwrap();
        self.empty_a().await;
    }

    /// The plane goes over its record, as it does on its timer.
    pub(super) async fn reconcile(&self) {
        let mut control = self.control();
        let look = control.reconcile_cluster(ReconcileClusterRequest::default());
        look.await.unwrap();
    }

    pub(super) async fn plan(&self) -> ClusterPlan {
        let mut control = self.control();
        let plan = control.get_cluster_plan(GetClusterPlanRequest::default());
        plan.await.unwrap().into_inner()
    }

    pub(super) async fn write(&self) {
        let plan = self.plan().await;
        let removes = |action: &PlacementAction| action.kind() == PlacementActionKind::DropReplica;
        let addr = match self.writes {
            Writes::AsRouted => &plan.topology[0].addr,
            Writes::ToTheOldNode if plan.actions.iter().any(removes) => &self.old_addr,
            Writes::ToTheOldNode => return,
        };
        let key = {
            let mut tried = self.tried.lock().unwrap();
            *tried += 1;
            format!("{} of the later cases", *tried)
        };
        if add_rows(addr, std::slice::from_ref(&key)).await.is_ok() {
            self.taken.lock().unwrap().push(format!("document {key}"));
        }
    }

    /// Both nodes do what the plan has for them, and a client writes in between,
    /// until `a` is empty.
    pub(super) async fn done(&self) {
        for _ in 0..10 {
            self.write().await;
            let _ = self.c.run_once().await;
            self.write().await;
            let _ = self.a.run_once().await;
            if self.a.shard_ids().is_empty() {
                return;
            }
        }
        panic!("the shard is still to move: {:?}", self.plan().await);
    }

    /// So much time passes for all, and nobody does anything in it.
    pub(super) fn let_pass(&self, time: Duration) {
        for agent in [&self.a, &self.c] {
            agent.inner.grants.let_pass(time);
        }
        self.record_of_the_plane.let_pass(time.as_millis() as u64);
    }

    pub(super) async fn lose(&self, node: &NodeAgent) {
        let others = [&self.a, &self.c].into_iter();
        let others: Vec<_> = others
            .filter(|it| it.node_id() != node.node_id() && it.lease().is_some())
            .collect();
        lose(&self.record_of_the_plane, node, &others).await;
    }

    /// What says that the shard of `a` is closed.
    pub(super) fn record(&self) -> PathBuf {
        record_of_move(&self.a.inner.config.data_dir, "", "s0").unwrap()
    }

    pub(super) async fn primary(&self) -> String {
        let mut copies = self.plan().await.replicas;
        copies.retain(|copy| copy.role() == ShardReplicaRole::Primary);
        assert_eq!(copies.len(), 1);
        copies.remove(0).node_id
    }

    /// Whether a client can write a row where the route leads.
    pub(super) async fn takes_writes(&self) -> bool {
        let before = self.taken.lock().unwrap().len();
        self.write().await;
        self.taken.lock().unwrap().len() > before
    }

    pub(super) fn ended(&self) {
        self.c.stop();
        std::fs::remove_dir_all(&self.dir).unwrap();
    }

    /// The texts that `c` has beside the first rows.
    pub(super) async fn moved(&self) -> Vec<String> {
        self.texts_of_c().await.split_off(ROWS as usize)
    }

    pub(super) async fn texts_of_c(&self) -> Vec<String> {
        let addr = self.c.shard_addr("s0").unwrap();
        let mut client = NodeServiceClient::connect(addr).await.unwrap();
        let rows = ROWS + *self.tried.lock().unwrap();
        let mut texts = Vec::new();
        // An answer has to fit in one message.
        for page in (0..rows).step_by(1_000) {
            let request = GetDocumentsRequest {
                doc_ids: (page..rows.min(page + 1_000)).collect(),
                ..Default::default()
            };
            let answer = client.get_documents(request).await.unwrap().into_inner();
            texts.extend(answer.documents.into_iter().map(|it| it.text));
        }
        texts
    }
}

/// `lost` is cut off for longer than its lease, once it has heard all that the plane
/// has to say. The `others` renew theirs.
pub(super) async fn lose(plane: &DurableControlPlane, lost: &NodeAgent, others: &[&NodeAgent]) {
    let half = lost.renew().await.unwrap().lease_ms.div_ceil(2);
    for _ in 0..2 {
        plane.let_pass(half);
        for agent in others.iter().chain([&lost]) {
            agent.inner.grants.let_pass(Duration::from_millis(half));
        }
        for agent in others {
            agent.renew().await.unwrap();
        }
    }
    let mut control = lost.control().await.unwrap();
    let request = ReconcileClusterRequest::default();
    let plan = control.reconcile_cluster(request).await.unwrap();
    let is_lost =
        |it: &ClusterNode| it.node_id == lost.node_id() && it.state() == ClusterNodeState::Expired;
    assert!(plan.into_inner().nodes.iter().any(is_lost));
}

/// The move comes to its end while a client writes to where the route leads,
/// and every row that it wrote is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_moves_while_a_client_writes_to_it() {
    let it = Move::begun("as-routed", Writes::AsRouted).await;
    it.done().await;
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    let before = it.moved().await.len();
    it.write().await;
    assert_eq!(it.moved().await.len(), before + 1);
    it.ended();
}

/// No row that the old node took goes with its copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_shard_has_the_rows_of_a_client_with_the_old_routes() {
    let it = Move::begun("old-node", Writes::ToTheOldNode).await;
    it.done().await;
    assert!(*it.tried.lock().unwrap() > 0);
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    it.ended();
}

/// The plane loses `a` while `c` waits for the last rows, so `c` takes over and
/// gets the writes. `a` takes no more of them since its lease has ended. It closes
/// the shard when it is back, and `c` completes the copy then, unless `a` has a row
/// that it lacks. That one is on `a` alone, which keeps its copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_took_over_from_a_lost_node_replaces_the_old_one() {
    for last_row in ["none", "before", "after"] {
        let it = Move::begun(&format!("lost-{last_row}"), Writes::AsRouted).await;
        // The second row comes with the log, after the image.
        for _ in 0..2 {
            it.write().await;
            it.c.run_once().await.unwrap();
        }
        assert_eq!(it.primary().await, "a");
        if last_row == "before" {
            it.write().await;
        }
        it.lose(&it.a).await;
        assert_eq!(it.primary().await, "c");
        it.c.run_once().await.unwrap();
        assert!(it.takes_writes().await);
        assert_eq!(it.c.stats().copies_completed.load(Ordering::Relaxed), 0);
        if last_row == "after" {
            let row = ["later".to_string()];
            add_rows(&it.old_addr, &row).await.unwrap_err();
        }
        it.a_is_back().await;
        it.a.run_once().await.unwrap();
        let late = add_rows(&it.old_addr, &["late".into()]).await;
        assert!(late.unwrap_err().to_string().contains(MOVES));

        let completed = it.c.run_once().await;
        it.a.run_once().await.unwrap();
        if last_row != "before" {
            completed.unwrap();
            assert!(it.a.shard_ids().is_empty());
            assert_eq!(it.moved().await, *it.taken.lock().unwrap());
        } else {
            let error = completed.unwrap_err();
            assert!(error.contains("that the primary may lack"), "{error}");
            assert_eq!(it.a.shard_ids(), ["s0"]);
        }
        assert_eq!(it.primary().await, "c");
        assert!(it.takes_writes().await);
        assert_eq!(it.c.stats().installs.load(Ordering::Relaxed), 1);
        it.a.stop();
        it.ended();
    }
}

/// The plane loses `a`, which `c` can still reach, while `c` makes its copy. `c`
/// is the primary with the report of that, and clients write to it from then on.
/// So it takes nothing more from `a`, whether the shard was to move or to have two
/// copies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_takes_over_with_its_report_from_a_lost_node() {
    for copies in [1, 2] {
        let it = Move::to_come(&format!("lost-before-{copies}"), Writes::AsRouted, copies).await;
        match copies {
            1 => it.empty_a().await,
            _ => assert_eq!(it.a.report_all().await, Ok(1)),
        }
        let before = it.plan().await;
        it.lose(&it.a).await;
        assert_eq!(it.primary().await, "a");
        let copy = it.c.execute_copy(&before.actions[0], &before).await;
        copy.unwrap();
        assert_eq!(it.primary().await, "c");
        // The client writes when `c` is about to read the log once more.
        assert_eq!(*it.tried.lock().unwrap(), 0);
        it.a_is_back().await;
        it.done().await;
        let taken = it.taken.lock().unwrap().clone();
        assert!(!taken.is_empty());
        assert_eq!(it.moved().await, taken);
        it.ended();
    }
}

/// A flush can come after the last row that the copy has read, and leaves a
/// record in the log that changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_is_nothing_that_a_copy_lacks() {
    let dir = directory("only-a-flush");
    let (_node, primary, _server) = filled(dir.join("a")).await;
    let health = || async { node_health(&primary, Default::default()).await.unwrap() };
    add_rows(&primary, &["later".into()]).await.unwrap();
    let written = health().await;
    let mut client = NodeServiceClient::connect(primary.clone()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    assert!(health().await.wal_high_watermark > written.wal_high_watermark);
    for (missed, lacks_a_row) in [(0, false), (1, true)] {
        let cursor = ReplicaCursor {
            primary: primary.clone(),
            replica: String::new(),
            wal_generation: written.wal_generation,
            clock: written.wal_high_watermark - missed,
            log_id: written.wal_log_id.clone(),
            log_earlier: Vec::new(),
        };
        assert_eq!(is_behind(&cursor).await, Ok(lacks_a_row), "{missed}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The record of the copy does not say whose image it has, so nobody knows
/// whether it has every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_with_an_unknown_image_does_not_replace_the_old_copy() {
    let it = Move::begun("unknown-image", Writes::AsRouted).await;
    it.c.run_once().await.unwrap();
    it.lose(&it.a).await;
    let forget = |placed: &mut PlacedShard| placed.image_of.clear();
    it.c.update_placed("s0", forget).unwrap();
    it.c.run_once().await.unwrap();
    assert!(it.takes_writes().await);
    it.a_is_back().await;
    it.a.run_once().await.unwrap();
    let error = it.c.run_once().await.unwrap_err();
    assert!(error.contains("is not known to have the rows"), "{error}");
    assert_eq!(it.c.stats().installs.load(Ordering::Relaxed), 1);
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    it.a.stop();
    it.ended();
}

/// `a` has stopped the writes when `c` is lost. It takes them again, but not
/// before the plane knows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_whose_move_is_called_off_takes_writes_again() {
    let it = Move::begun("called-off", Writes::AsRouted).await;
    it.c.run_once().await.unwrap();
    assert!(it.takes_writes().await);
    it.a.run_once().await.unwrap();
    assert!(!it.takes_writes().await);
    let action = it.plan().await.actions[0].action_id;
    assert_eq!(it.plan().await.replicas[0].closed_for, action);

    it.lose(&it.c).await;
    let mut deaf = ScriptedPlane::new(0, &[60_000]);
    deaf.refused = &["s0"];
    let deaf = channel_to(ClusterControlServer::new(deaf));
    let reached = it.a.inner.control.lock().unwrap().take();
    *it.a.inner.control.lock().unwrap() = Some(ClusterControlClient::new(deaf));
    it.a.settle_moves(&it.plan().await).await.unwrap_err();
    assert!(!it.takes_writes().await && it.record().is_file());
    *it.a.inner.control.lock().unwrap() = reached;
    it.a.run_once().await.unwrap();
    assert!(it.takes_writes().await && is_absent(&it.record()));
    // What `a` said before does not end the move any more.
    let plan = it.plan().await;
    assert_eq!(plan.replicas[0].closed_for, 0);
    assert_ne!(plan.actions[0].action_id, action);
    it.a.stop();
    it.ended();
}

/// The old node starts again after the move, and a client is there before the
/// node has asked the plane for anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_shard_takes_no_writes_after_a_start() {
    let it = Move::begun("to-go", Writes::ToTheOldNode).await;
    it.c.run_once().await.unwrap();
    it.a.run_once().await.unwrap();
    it.c.set_before_complete(None);
    it.c.run_once().await.unwrap();
    assert_eq!(it.primary().await, "c");
    // Another test can take the port in between.
    let any_port = |placed: &mut PlacedShard| placed.port = 0;
    it.a.update_placed("s0", any_port).unwrap();
    let shard = it.a.shards().remove("s0").unwrap();
    shard.stop().await;

    let again = over(it.plane.clone(), it.a.inner.config.clone());
    assert_eq!(again.open_placed().await.unwrap(), ["s0"]);
    let addr = again.shard_addr("s0").unwrap();
    let refused = add_rows(&addr, &["late".into()]).await.unwrap_err();
    assert!(refused.to_string().contains(MOVES), "{refused}");
    // As if the record had been lost. That the shard is closed for another reason
    // as well changes nothing.
    again.forget_move("s0").unwrap();
    let node = again.served("s0").unwrap().node;
    node.lift_ingest_fence(MOVES);
    again.register().await.unwrap();
    node.fence_clients("it splits".into());
    again.first_report().await.unwrap();
    assert!(it.record().is_file());
    node.lift_ingest_fence("it splits");
    assert_eq!(node.fence_of_clients().as_deref(), Some(MOVES));
    drop(node);
    add_rows(&addr, &["late".into()]).await.unwrap_err();
    again.run_once().await.unwrap();
    assert!(again.shard_ids().is_empty() && is_absent(&it.record()));
    it.ended();
}

/// Give the plane its record of `node` as the primary of `shard`. A copy placed
/// by hand has none, and the plane promotes no copy it cannot show holds the
/// writes a primary took; with one copy there is nothing to lose.
pub(super) async fn on_record_as_primary(
    control: &mut ClusterControlClient<Channel>,
    shard: &str,
    node: &str,
) {
    let request = crate::pb::ForcePromoteReplicaRequest {
        shard_id: shard.into(),
        node_id: node.into(),
        accept_record_loss: true,
        ..Default::default()
    };
    control.force_promote_replica(request).await.unwrap();
}
