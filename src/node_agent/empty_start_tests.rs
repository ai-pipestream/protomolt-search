//! A node that has a shard from its configuration comes back with an empty disk.

use std::path::PathBuf;

use crate::http2::Channel;
use tonic::Code;

use super::lifecycle_tests::channel_to;
use super::moves_tests::lose;
use super::split::retry_tests::{
    add_rows, agent_with, directory, empty, filled, install_from, load, shard_config,
    try_to_install, ROWS,
};
use super::{closed_tests::over, host::node_health, wait_for_the_plan, NodeAgent, ServedShard};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::node::NodeServiceImpl;
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    AddDocumentsRequest, ClusterPlan, CompactShardRequest, HealthResponse, ReconcileClusterRequest,
    ReportShardRequest, ShardReplicaRole, ShardReplicaState,
};

const CLOSED: &str = "without the rows that the control plane knows of";

/// `a` has the shard, and `c` its copy if there is one.
pub(super) struct Pair {
    pub(super) dir: PathBuf,
    pub(super) plane: Channel,
    pub(super) clock: DurableControlPlane,
    pub(super) a: NodeAgent,
    pub(super) c: NodeAgent,
}

/// `node`, which has the shard from its configuration, at `addr`.
pub(super) fn configured(
    dir: PathBuf,
    plane: &Channel,
    node: NodeServiceImpl,
    addr: String,
) -> NodeAgent {
    let shard = ServedShard::configured("s0", node, addr, Some((0, u64::MAX)));
    let a = agent_with(&dir, "a", "http://plane", vec![shard]);
    *a.inner.control.lock().unwrap() = Some(ClusterControlClient::new(plane.clone()));
    a
}

impl Pair {
    /// `copies` counts that of `a`.
    pub(super) async fn new(name: &str, copies: usize) -> Self {
        let dir = directory(&format!("empty-start-{name}"));
        let (node, addr, _) = filled(dir.join("source")).await;
        Self::of(dir, copies, node, addr, ROWS).await
    }

    /// [`Self::new`], with a copy of the same generation as the shard.
    pub(super) async fn not_compacted(name: &str) -> Self {
        let dir = directory(&format!("empty-start-{name}"));
        let (node, addr, _) = filled(dir.join("source")).await;
        let it = Self::over(dir, 2, node, addr);
        it.copy(2, ROWS).await;
        it
    }

    /// With the shard `node` at `addr`, which has `rows` rows.
    async fn of(
        dir: PathBuf,
        copies: usize,
        node: NodeServiceImpl,
        addr: String,
        rows: u64,
    ) -> Self {
        let it = Self::over(dir, copies, node, addr);
        // The log that the copy is made from is not the first one.
        it.compact().await;
        it.copy(copies, rows).await;
        it
    }

    fn over(dir: PathBuf, copies: usize, node: NodeServiceImpl, addr: String) -> Self {
        let clock = DurableControlPlane::in_memory(ControlPolicy {
            replication_factor: copies,
            split_rows: u64::MAX,
            compact_segments: u32::MAX,
            merge_rows: 0,
            ..Default::default()
        })
        .with_a_still_clock();
        let plane = channel_to(ClusterControlService::new(clock.clone()).into_server(1 << 20));
        let a = configured(dir.join("a"), &plane, node, addr);
        let c = agent_with(&dir.join("c"), "c", "http://plane", Vec::new());
        let c = over(plane.clone(), c.inner.config.clone());
        Self {
            dir,
            plane,
            clock,
            a,
            c,
        }
    }

    async fn copy(&self, copies: usize, rows: u64) {
        self.a.register().await.unwrap();
        if copies > 1 {
            self.c.register().await.unwrap();
        }
        self.a.report_all().await.unwrap();
        if copies > 1 {
            self.c.run_once().await.unwrap();
            assert_eq!(self.rows_of_c().await, rows);
        }
    }

    pub(super) async fn compact(&self) {
        let addr = self.a.shard_addr("s0").unwrap();
        let mut client = NodeServiceClient::connect(addr).await.unwrap();
        let compact = CompactShardRequest::default();
        client.compact_shard(compact).await.unwrap();
    }

    /// `a` starts again with the files of the shard at `index`.
    pub(super) async fn starts_again(&self, index: &str) -> NodeAgent {
        let config = shard_config(Some(self.dir.join(index)));
        let node = NodeServiceImpl::open(config, None).unwrap();
        wait_for_the_plan("s0", Some((0, u64::MAX)), &node);
        self.is_a(node).await
    }

    /// The node `a` around this shard. Its other files are where they were.
    async fn is_a(&self, node: NodeServiceImpl) -> NodeAgent {
        let (addr, _) = crate::harness::serve_node(node.clone()).await;
        let a = configured(self.dir.join("a"), &self.plane, node, addr);
        a.register().await.unwrap();
        a
    }

    pub(super) async fn rows_of_c(&self) -> u64 {
        let addr = self.c.shard_addr("s0").unwrap();
        node_health(&addr, Default::default())
            .await
            .unwrap()
            .bm25_docs
    }

    pub(super) async fn record_of(&self, node_id: &str) -> ShardReplicaState {
        let copies = self.c.plan().await.unwrap().replicas;
        let copy = copies.into_iter().find(|copy| copy.node_id == node_id);
        copy.unwrap()
    }

    pub(super) fn end(self) {
        self.c.stop();
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

pub(super) async fn writes_to(a: &NodeAgent, row: &str) -> Result<(), tonic::Status> {
    load(&a.shard_addr("s0").unwrap(), &[row.to_string()]).await
}

/// No call gets an answer that looks like that of an empty shard.
pub(super) async fn assert_closed(a: &NodeAgent) {
    let refused = writes_to(a, "of a client").await.unwrap_err();
    let health = node_health(&a.shard_addr("s0").unwrap(), Default::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable);
    for why in [refused.message(), &health] {
        assert!(why.contains(CLOSED), "{why}");
    }
}

/// The rows of `c` are the only ones there are: no log, no image and no write to `a`
/// may replace them, while `a` is still the primary or after `c` has taken over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_shard_takes_nothing_from_its_good_copy() {
    for is_lost in [false, true] {
        let it = Pair::new(&format!("copy-{is_lost}"), 2).await;
        if is_lost {
            lose(&it.clock, &it.a, &[&it.c]).await;
            it.c.run_once().await.unwrap();
            assert_eq!(it.record_of("c").await.role(), ShardReplicaRole::Primary);
        }
        let again = it.starts_again("empty").await;
        for _ in 0..4 {
            again.report_all().await.unwrap();
            let _ = again.run_once().await;
            assert_closed(&again).await;
            let _ = it.c.run_once().await;
            it.c.report_all().await.unwrap();
        }
        assert_eq!(it.rows_of_c().await, ROWS);
        let (a, c) = (it.record_of("a").await, it.record_of("c").await);
        // The files of `a` can be on a disk that is not mounted.
        let role = match is_lost {
            true => ShardReplicaRole::Primary,
            false => ShardReplicaRole::Replica,
        };
        assert!(c.ready && c.role() == role, "{c:?}");
        assert!(!a.ready && a.closed.contains(CLOSED), "{a:?}");
        it.end();
    }
}

/// `c` can reach the empty shard before `a` has found out, and `a` can be one that
/// never does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_refuses_the_image_of_a_shard_that_began_anew() {
    let it = Pair::new("image", 2).await;
    // This one opens its shard without a look at the plan.
    let config = shard_config(Some(it.dir.join("empty")));
    let empty = NodeServiceImpl::open(config, None).unwrap();
    let again = it.is_a(empty).await;
    writes_to(&again, "of a client").await.unwrap();
    let empty = again.served("s0").unwrap();
    let as_new = Default::default();
    let mut report = again.replica_state(&empty, &as_new).await.unwrap().unwrap();
    assert!(report.ready && report.rows == 1, "{report:?}");
    // One that does not know which log it began with.
    report.first_log_id = None;
    let report = ReportShardRequest {
        node_id: "a".into(),
        lease_token: again.lease().unwrap().lease_token,
        replica: Some(report),
        number: 1_000,
        ..Default::default()
    };
    let mut control = ClusterControlClient::new(it.plane.clone());
    control.report_shard(report).await.unwrap();
    let request = ReconcileClusterRequest::default();
    control.reconcile_cluster(request).await.unwrap();
    // Its log does not place that of `c` behind it, nor the other way round, so the
    // plane lays no image over `c` and names the way out; `c` takes nothing.
    for _ in 0..2 {
        let _ = it.c.run_once().await;
        assert_eq!(it.rows_of_c().await, ROWS);
    }
    let plan = it.c.plan().await.unwrap();
    let mut refused = plan.refused_actions.iter();
    let names_c = |it: &crate::pb::RefusedPlacementAction| {
        it.reason.contains("node \"c\"") && it.reason.contains("give-up-copy")
    };
    assert!(refused.any(names_c), "{:?}", plan.refused_actions);
    // An image that came all the same goes in no more than before.
    let began_anew = empty.node.first_log_id();
    let here = it.c.served("s0").unwrap().node;
    let refused = super::began_anew::check_same_shard("s0", &here, &began_anew).unwrap_err();
    assert!(refused.contains("began anew without the rows"), "{refused}");
    it.end();
}

/// A restart, and compactions that the plane never heard of, change nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_with_its_files_goes_on() {
    let it = Pair::new("files", 2).await;
    for _ in 0..3 {
        it.compact().await;
    }
    let shard = it.a.shards().remove("s0").unwrap();
    drop(shard);
    let again = it.starts_again("source").await;
    again.report_all().await.unwrap();
    again.run_once().await.unwrap();
    let a = it.record_of("a").await;
    assert!(a.ready && a.rows == ROWS, "{a:?}");
    let addr = again.shard_addr("s0").unwrap();
    add_rows(&addr, &["one more".into()]).await.unwrap();
    it.end();
}

/// An operator loads a new shard with a backup of another one before its node has read
/// that it leads. The plane knows the shard already, and so does its copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_shard_that_gets_a_backup_goes_on() {
    for copies in [1, 2] {
        let dir = directory(&format!("empty-start-loaded-{copies}"));
        let (_, backup, _other) = filled(dir.join("other")).await;
        let (node, addr, _) = empty(dir.join("source")).await;
        let first_log_id = node.first_log_id();
        let it = Pair::of(dir, copies, node.clone(), addr.clone(), 0).await;
        for _ in 0..2 {
            install_from(&addr, &backup).await;
            for _ in 0..2 {
                it.a.report_all().await.unwrap();
                let a = it.record_of("a").await;
                assert!(a.ready && a.closed.is_empty() && a.rows == ROWS, "{a:?}");
                if copies > 1 {
                    it.c.run_once().await.unwrap();
                    assert_eq!(it.rows_of_c().await, ROWS);
                }
            }
            assert_eq!(node.first_log_id(), first_log_id);
        }
        it.end();
    }
}

/// It is the shard of its image, and has none yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_waits_for_its_first_image_names_no_first_log() {
    let it = Pair::new("waits", 2).await;
    assert!(!it.record_of("c").await.first_log_id().is_empty());
    it.c.update_placed("s0", |placed| placed.installed = false)
        .unwrap();
    it.c.report_all().await.unwrap();
    assert_eq!(it.record_of("c").await.first_log_id, None);
    it.end();
}

/// An operator gives the copy a backup, and it goes on as the copy that it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_without_rows_keeps_its_name_when_it_gets_a_backup() {
    let dir = directory("empty-start-placed");
    let (_, backup, _other) = filled(dir.join("other")).await;
    let (node, addr, _) = empty(dir.join("source")).await;
    let first_log_id = node.first_log_id();
    let it = Pair::of(dir, 2, node, addr, 0).await;
    it.c.report_all().await.unwrap();
    install_from(&it.c.shard_addr("s0").unwrap(), &backup).await;
    let copy = it.c.served("s0").unwrap();
    assert_eq!(copy.node.first_log_id(), first_log_id);
    it.end();
}

/// Nobody else has the rows. The shard does not look like an empty one that is well,
/// until somebody says that they are lost for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_only_copy_begins_anew_once_it_is_given_up() {
    let it = Pair::new("given-up", 1).await;
    let give_up = || {
        let data_dir = &it.a.inner.config.data_dir;
        super::give_up_copy(data_dir, "", "s0").unwrap();
    };
    for (index, row) in [("empty", "first"), ("empty again", "second")] {
        let again = it.starts_again(index).await;
        again.report_all().await.unwrap();
        assert_closed(&again).await;
        assert!(it.record_of("a").await.closed.contains(CLOSED));
        give_up();
        again.report_all().await.unwrap();
        writes_to(&again, row).await.unwrap();
        // It counts for the files that are lost now, and not for the new ones.
        again.report_all().await.unwrap();
        assert!(!again.is_removed("s0") && !again.is_given_up("s0"));
        let a = it.record_of("a").await;
        assert!(a.ready && a.rows == 1, "{a:?}");
    }
    it.end();
}

/// It is no reason to go on as an empty shard that another node has the rows. That one
/// takes over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_is_given_up_stays_closed_while_another_node_has_a_copy() {
    let it = Pair::new("given-up-one", 2).await;
    let again = it.starts_again("empty").await;
    super::give_up_copy(&again.inner.config.data_dir, "", "s0").unwrap();
    for _ in 0..3 {
        again.report_all().await.unwrap();
        assert_closed(&again).await;
        let a = it.record_of("a").await;
        assert!(a.given_up && a.removed && !a.ready, "{a:?}");
        let _ = it.c.run_once().await;
        it.c.report_all().await.unwrap();
    }
    assert_eq!(it.record_of("c").await.role(), ShardReplicaRole::Primary);
    assert_eq!(it.rows_of_c().await, ROWS);
    it.end();
}

/// The plan can name the other copies before that of this node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_is_well_again_is_not_given_up_any_more() {
    let dir = directory("well-again");
    let (node, addr, _server) = filled(dir.join("source")).await;
    let first_log_id = node.first_log_id();
    let a = agent_with(&dir, "a", "http://plane", Vec::new());
    let shard = ServedShard::configured("s0", node, addr, None);
    let copy_on = |node_id: &str| ShardReplicaState {
        shard_id: "s0".into(),
        node_id: node_id.into(),
        first_log_id: Some(first_log_id.clone()),
        ..Default::default()
    };
    let health = HealthResponse {
        wal_first_log_id: first_log_id.clone(),
        ..Default::default()
    };
    for nodes in [["a", "b", "c"], ["b", "a", "c"], ["b", "c", "a"]] {
        super::give_up_copy(&a.inner.config.data_dir, "", "s0").unwrap();
        assert!(a.is_given_up("s0"));
        let plan = ClusterPlan {
            replicas: nodes.map(copy_on).into(),
            ..Default::default()
        };
        assert!(!a.close_if_begun_anew(&shard, &plan, &health).unwrap());
        assert!(!a.is_given_up("s0"), "{nodes:?}");
        // An image came while the node looked, so what it read is of another shard.
        let before = HealthResponse {
            wal_first_log_id: "before the image".into(),
            ..Default::default()
        };
        let mut plan = plan;
        for copy in &mut plan.replicas {
            copy.first_log_id = Some("before the image".into());
        }
        assert!(a.close_if_begun_anew(&shard, &plan, &before).is_err());
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A copy that was removed has no rows. A shard that names no first log is older than
/// its log, so it began with rows, and nothing can be said of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_copy_with_other_rows_closes_a_shard() {
    let dir = directory("other-rows");
    let a = agent_with(&dir, "a", "http://plane", Vec::new());
    for (own, known, removed, is_closed) in [
        ("one", "one", false, false),
        ("one", "another", false, true),
        ("one", "", false, true),
        ("one", "another", true, false),
        ("", "another", false, false),
        ("", "", false, false),
    ] {
        let copy = ShardReplicaState {
            shard_id: "s0".into(),
            node_id: "c".into(),
            removed,
            first_log_id: Some(known.into()),
            rows: ROWS,
            ..Default::default()
        };
        let plan = ClusterPlan {
            replicas: vec![copy],
            ..Default::default()
        };
        let lacks = a.begun_anew("s0", &plan, own, true).unwrap();
        let case = format!("{own:?} beside {known:?}, removed: {removed}");
        assert_eq!(lacks.is_some(), is_closed, "{case}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `c` has rows of another shard with the same name, as when the plane lost its records.
/// The one here is closed then, unless `b` has rows of it: nobody could say which of the
/// two is wrong, and `c` takes no image of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_with_a_good_copy_is_not_closed_for_a_third_one() {
    let dir = directory("third-copy");
    let a = agent_with(&dir, "a", "http://plane", Vec::new());
    let copy = |node_id: &str, first_log_id: &str, rows| ShardReplicaState {
        shard_id: "s0".into(),
        node_id: node_id.into(),
        first_log_id: Some(first_log_id.into()),
        rows,
        ..Default::default()
    };
    for (rows_of_b, rows_of_c, is_closed) in [(1, 1, false), (0, 1, true), (0, 0, false)] {
        for is_on_record in [true, false] {
            let mut replicas = vec![copy("b", "one", rows_of_b), copy("c", "other", rows_of_c)];
            replicas.extend(is_on_record.then(|| copy("a", "one", 1)));
            let plan = ClusterPlan {
                replicas,
                ..Default::default()
            };
            let is_empty = !is_on_record;
            let lacks = a.begun_anew("s0", &plan, "one", is_empty).unwrap();
            let case = format!("{rows_of_b} and {rows_of_c} rows, on record: {is_on_record}");
            assert_eq!(lacks.is_some(), is_closed, "{case}");
        }
    }
    let lacks = |replicas: Vec<ShardReplicaState>| {
        let has_rows = |copy: &ShardReplicaState| copy.node_id == "a" && copy.rows > 0;
        let is_empty = !replicas.iter().any(has_rows);
        let plan = ClusterPlan {
            replicas,
            ..Default::default()
        };
        a.begun_anew("s0", &plan, "one", is_empty).unwrap()
    };
    // `c` had rows before its first log, so it can be a copy of the one on record.
    assert_eq!(lacks(vec![copy("a", "one", 1), copy("c", "", 1)]), None);
    // An empty shard has nothing to lose, unless the node of `c` doesn't say what it has.
    assert!(lacks(vec![copy("a", "one", 0), copy("c", "", 1)]).is_some());
    let unsaid = ShardReplicaState {
        first_log_id: None,
        ..copy("c", "", 1)
    };
    assert_eq!(lacks(vec![copy("a", "one", 0), unsaid]), None);
    // It waits for its first image.
    assert_eq!(lacks(vec![copy("c", "", 0)]), None);
    // That the shard here is lost for good is over once it can go on.
    super::give_up_copy(&a.inner.config.data_dir, "", "s0").unwrap();
    assert!(lacks(vec![copy("a", "one", 1), copy("c", "other", 1)]).is_some());
    assert!(a.is_given_up("s0"));
    assert_eq!(lacks(vec![copy("a", "one", 1)]), None);
    assert!(!a.is_given_up("s0"));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The node can find out while somebody writes to the shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_is_closed_takes_nothing_from_an_open_stream() {
    let dir = directory("open-while-closed");
    let (node, addr, _server) = filled(dir.join("source")).await;
    let (documents, stream) = tokio::sync::mpsc::channel(1);
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let stream = tokio_stream::wrappers::ReceiverStream::new(stream);
    let call = tokio::spawn(async move { client.add_documents(stream).await });
    while !node_health(&addr, Default::default())
        .await
        .unwrap()
        .ingest_active
    {
        tokio::task::yield_now().await;
    }
    node.close_for(Some("it has no files".into()));
    let document = AddDocumentsRequest {
        text: "one more".into(),
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    };
    // The call can be over by now.
    let _ = documents.send(document).await;
    drop(documents);
    let refused = call.await.unwrap().unwrap_err();
    assert!(refused.message().contains("it has no files"), "{refused}");
    node.close_for(None);
    assert_eq!(
        node_health(&addr, Default::default())
            .await
            .unwrap()
            .bm25_docs,
        ROWS
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Before the node has read the plan, a new shard looks to everybody like one that lacks
/// its rows. Afterwards it is a new one if the plane knows nothing of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_shard_waits_for_the_plan() {
    let it = Pair::new("before-the-plan", 1).await;
    let other = DurableControlPlane::in_memory(ControlPolicy::default());
    let other = channel_to(ClusterControlService::new(other).into_server(1 << 20));
    let opened = |index: &str, range| {
        let node = NodeServiceImpl::open(shard_config(Some(it.dir.join(index))), None).unwrap();
        wait_for_the_plan("s0", range, &node);
        node
    };
    let source = it.a.shard_addr("s0").unwrap();
    let whole = Some((0, u64::MAX));
    assert_eq!(opened("source", whole).closed_for(), None, "it has rows");
    // The plane does not know such a shard.
    assert_eq!(opened("no-range", None).closed_for(), None);
    for (index, plane, is_known) in [("new", &other, false), ("empty", &it.plane, true)] {
        let node = opened(index, whole);
        let (addr, _server) = crate::harness::serve_node(node.clone()).await;
        let why = "has not read yet whether the control plane knows of its rows";
        assert!(node_health(&addr, Default::default())
            .await
            .unwrap_err()
            .contains(why));
        // Whether the shard would be that of the image depends on the answer.
        let refused = try_to_install(&addr, &source).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable);
        assert!(refused.message().contains(why), "{refused}");
        let dir = it.dir.join(format!("agent-{index}"));
        let a = configured(dir, plane, node.clone(), addr);
        a.register().await.unwrap();
        a.report_all().await.unwrap();
        assert_eq!(node.closed_for().is_some(), is_known);
        match is_known {
            true => assert_closed(&a).await,
            false => writes_to(&a, "first").await.unwrap(),
        }
    }
    it.end();
}
