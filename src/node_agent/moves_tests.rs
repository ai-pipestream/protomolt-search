//! A shard that moves to another node while clients write to it.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tonic::transport::Channel;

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
    ReconcileClusterRequest, RenewNodeLeaseRequest, ShardReplicaRole,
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
        let dir = directory(tag);
        let plane = DurableControlPlane::in_memory(ControlPolicy {
            replication_factor: copies,
            split_rows: u64::MAX,
            compact_segments: u32::MAX,
            merge_rows: 0,
            ..Default::default()
        });
        let plane = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
        let [a, c] = ["a", "c"].map(|node_id| {
            let agent = agent_with(&dir.join(node_id), node_id, "http://plane", Vec::new());
            over(plane.clone(), agent.inner.config.clone())
        });
        let placed = PlacedShard {
            shard_id: "s0".into(),
            hash_hi: u64::MAX,
            slot_limit: Some(1 << 20),
            ready: true,
            leads: true,
            ..Default::default()
        };
        let old_addr = a.serve_placed(placed).await.unwrap();
        fill(&old_addr).await;
        a.register().await.unwrap();
        assert_eq!(a.report_all().await, Ok(1));
        on_record_as_primary(&mut ClusterControlClient::new(plane.clone()), "s0", "a").await;
        assert_eq!(a.report_all().await, Ok(1));
        c.register().await.unwrap();
        let it = Arc::new(Self {
            dir,
            plane,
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

    pub(super) async fn lose(&self, node: &NodeAgent) {
        lose(&mut self.control(), node).await;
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
        let request = GetDocumentsRequest {
            doc_ids: (0..ROWS + *self.tried.lock().unwrap()).collect(),
            ..Default::default()
        };
        let documents = client.get_documents(request).await.unwrap().into_inner();
        documents.documents.into_iter().map(|it| it.text).collect()
    }
}

/// The plane hears nothing from `node` any more, and takes it for lost.
pub(super) async fn lose(control: &mut ClusterControlClient<Channel>, node: &NodeAgent) {
    let last = RenewNodeLeaseRequest {
        node_id: node.node_id().into(),
        lease_token: node.lease().unwrap().lease_token,
        // The shortest that there is.
        lease_ms: 1_000,
        ..Default::default()
    };
    control.renew_node_lease(last).await.unwrap();
    let is_lost =
        |it: &ClusterNode| it.node_id == node.node_id() && it.state() == ClusterNodeState::Expired;
    loop {
        let request = ReconcileClusterRequest::default();
        let plan = control.reconcile_cluster(request).await.unwrap();
        if plan.into_inner().nodes.iter().any(is_lost) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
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
/// gets the writes. Clients with the first routes can still write to `a`, until
/// that is back and closes the shard. `c` completes the copy then, unless `a` has
/// a row that it lacks. That one is on `a` alone, which keeps its copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_took_over_from_a_lost_node_replaces_the_old_one() {
    for (nth, last_row) in ["none", "before", "after"].into_iter().enumerate() {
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
            add_rows(&it.old_addr, &row).await.unwrap();
        }
        it.a_is_back().await;
        it.a.run_once().await.unwrap();
        let late = add_rows(&it.old_addr, &["late".into()]).await;
        assert!(late.unwrap_err().to_string().contains(MOVES));

        let completed = it.c.run_once().await;
        it.a.run_once().await.unwrap();
        if nth == 0 {
            completed.unwrap();
            assert!(it.a.shard_ids().is_empty());
            assert_eq!(it.moved().await, *it.taken.lock().unwrap());
        } else {
            let error = completed.unwrap_err();
            assert!(error.contains("that the primary lacks"), "{error}");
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
    let health = || async { node_health(&primary).await.unwrap() };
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

/// The plane with three nodes registered, and shard s0 on `b` the way the plane
/// has it after a copy: `b`'s file describes a finished copy that leads, and the
/// plane's record names `b` the primary. No placement action made this copy, so
/// the record is set with ForcePromoteReplica; there is no other copy to lose
/// records to.
async fn three_with_s0_on_b(dir: &Path) -> (ClusterControlClient<Channel>, [NodeAgent; 3]) {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 3,
        split_rows: u64::MAX,
        compact_segments: u32::MAX,
        merge_rows: 0,
        ..Default::default()
    });
    let plane = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
    let mut control = ClusterControlClient::new(plane.clone());
    let agents = ["a", "b", "c"].map(|node_id| {
        let agent = agent_with(&dir.join(node_id), node_id, "http://plane", Vec::new());
        over(plane.clone(), agent.inner.config.clone())
    });
    for agent in &agents {
        agent.inner.disk.set((1 << 40, 1 << 30)).unwrap();
    }
    let [a, b, c] = &agents;
    let placed = PlacedShard {
        shard_id: "s0".into(),
        hash_hi: u64::MAX,
        slot_limit: Some(1 << 20),
        ready: true,
        leads: true,
        ..Default::default()
    };
    fill(&b.serve_placed(placed).await.unwrap()).await;
    b.register().await.unwrap();
    b.report_all().await.unwrap();
    on_record_as_primary(&mut control, "s0", "b").await;
    a.register().await.unwrap();
    c.register().await.unwrap();
    (control, agents)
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

/// What each node holds of s0 after step `nth`.
async fn print_copies(nth: usize, agents: &[NodeAgent]) {
    for agent in agents {
        let placed = agent.placed("s0").map(|it| {
            (
                it.image_of,
                it.cursor_generation,
                it.cursor_clock,
                it.source_generation,
            )
        });
        let Some(addr) = agent.shard_addr("s0") else {
            println!("step {nth} {}: no copy", agent.node_id());
            continue;
        };
        let health = node_health(&addr).await.unwrap();
        println!(
            "step {nth} {}: {placed:?} log {} rows {}",
            agent.node_id(),
            health.wal_generation,
            health.document_slots
        );
    }
}

/// Three nodes, each with a copy, that are emptied and come back in turn, and one
/// of them is away for a while. A copy that is removed and made again has a log
/// with the number of the one before, and `b` has read that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_goes_round_nodes_that_are_emptied_in_turn() {
    let dir = directory("in-turn");
    let (mut control, agents) = three_with_s0_on_b(&dir).await;
    let [a, b, c] = &agents;
    let rounds = async |nodes: &[&NodeAgent]| {
        let mut said = Vec::new();
        for agent in nodes.repeat(6) {
            let reported = agent.report_all().await.map(|_| ());
            for done in [reported, agent.run_once().await] {
                if let Err(error) = done {
                    said.push(format!("{}: {error}", agent.node_id()));
                }
            }
        }
        said
    };
    let primary = async || {
        let mut copies = c.plan().await.unwrap().replicas;
        copies.retain(|copy| copy.role() == ShardReplicaRole::Primary);
        assert_eq!(copies.len(), 1);
        copies.remove(0)
    };
    rounds(&[b, a, c]).await;
    let mut taken = 0;
    // Who is emptied, who takes over, who is there, and who is lost before.
    let steps: [(&NodeAgent, &str, &[&NodeAgent], bool); 4] = [
        (b, "a", &[a, c], false),
        (a, "c", &[c], true),
        (c, "a", &[a, b], false),
        (a, "b", &[b, c], false),
    ];
    for (nth, (emptied, to, others, is_b_lost)) in steps.into_iter().enumerate() {
        if is_b_lost {
            lose(&mut control, b).await;
        }
        for row in 0..2 {
            let addr = primary().await.addr;
            let row = format!("row {row} of step {nth}");
            add_rows(&addr, &[row]).await.unwrap();
            taken += 1;
        }
        let request = DrainNodeRequest {
            node_id: emptied.node_id().into(),
            lease_token: emptied.lease().unwrap().lease_token,
            collection: String::new(),
        };
        control.drain_node(request).await.unwrap();
        let there: Vec<_> = [emptied]
            .into_iter()
            .chain(others.iter().copied())
            .collect();
        let said = rounds(&there).await;
        println!("step {nth}: {said:#?}");
        let last = said.last();
        assert!(emptied.shard_ids().is_empty(), "step {nth}: {last:?}");
        let now = primary().await;
        assert_eq!(
            (now.node_id.as_str(), now.rows),
            (to, ROWS + taken),
            "{nth}"
        );
        emptied.register().await.unwrap();
        if is_b_lost {
            b.register().await.unwrap();
        }
        let said = rounds(&[a, b, c]).await;
        println!("step {nth}, all are back: {said:#?}");
        print_copies(nth, &agents).await;
    }
    for agent in &agents {
        agent.stop();
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
