//! Another image for a copy that is ready: it goes on being one that can take
//! over, whatever is lost or written meanwhile.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use crate::http2::Channel;
use tonic::codegen::{http, Service};
use tonic::server::NamedService;

use super::*;
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::node_agent::lifecycle_tests::channel_over;
use crate::node_agent::moves_tests::lose;
use crate::node_agent::split::retry_tests::Server;
use crate::node_agent::{Hook, ServedShard};
use crate::pb::{CompactShardRequest, DeleteDocumentsRequest, FlushRequest, GetClusterPlanRequest};

#[path = "compacted_tests.rs"]
mod compacted;

/// A plane that runs `first` before it says what the plan is.
#[derive(Clone)]
struct WhenAsked<S> {
    plane: S,
    first: Hook,
}

impl<S: NamedService> NamedService for WhenAsked<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B> Service<http::Request<B>> for WhenAsked<S>
where
    S: Service<http::Request<B>> + Clone + Send + 'static,
    S::Future: Send,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = tonic::codegen::BoxFuture<S::Response, S::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let Self { mut plane, first } = self.clone();
        Box::pin(async move {
            if request.uri().path().ends_with("/GetClusterPlan") {
                first().await;
            }
            plane.call(request).await
        })
    }
}

/// The shard `s0` of `a`, and the ready copy that `b` has of it. The log of `a`
/// has a new generation since, so the copy needs another image.
struct Scene {
    dir: std::path::PathBuf,
    plane: Channel,
    clock: DurableControlPlane,
    a: NodeAgent,
    a_addr: String,
    a_server: Mutex<Option<Server>>,
    b: NodeAgent,
}

const FIRST: [&str; 2] = ["one before", "two before"];
const LATER: [&str; 2] = ["one later", "two later"];

impl Scene {
    /// `between` runs when the new image is there and the copy has the old one
    /// still.
    async fn new<F>(
        tag: &str,
        between: impl Fn(Arc<Scene>) -> F + Send + Sync + 'static,
    ) -> Arc<Self>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let scene = Self::begun(tag, between).await;
        scene.is_copied().await;
        scene.begin_a_new_log().await;
        scene
    }

    /// There is no copy yet.
    async fn begun<F>(
        tag: &str,
        between: impl Fn(Arc<Scene>) -> F + Send + Sync + 'static,
    ) -> Arc<Self>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        Self::set_up(tag, between, true, 2).await
    }

    /// There is no copy yet. With `fill` false the shard had only the rows of
    /// [`FIRST`], deleted and then compacted away: its image has no rows, which
    /// a shard that never sealed one cannot give (an export needs a catalog).
    /// The plane wants `copies` copies of the shard.
    async fn set_up<F>(
        tag: &str,
        between: impl Fn(Arc<Scene>) -> F + Send + Sync + 'static,
        fill: bool,
        copies: usize,
    ) -> Arc<Self>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let dir = directory(tag);
        let (node, a_addr, server) = match fill {
            true => filled(dir.join("a")).await,
            false => empty(dir.join("a")).await,
        };
        add(&a_addr, FIRST).await;
        if !fill {
            emptied(&a_addr).await;
        }
        let shard = ServedShard::configured("s0", node, a_addr.clone(), Some((0, u64::MAX)));
        let plane = DurableControlPlane::in_memory(ControlPolicy {
            replication_factor: copies,
            split_rows: u64::MAX,
            compact_segments: u32::MAX,
            merge_rows: 0,
            ..Default::default()
        })
        .with_a_still_clock();
        let clock = plane.clone();
        let plane = ClusterControlService::new(plane).into_server(1 << 20);
        let a = agent_with(&dir.join("a-node"), "a", "http://plane", vec![shard]);
        let b = agent_with(&dir.join("b-node"), "b", "http://plane", Vec::new());
        let scene = Arc::new_cyclic(|scene: &std::sync::Weak<Self>| {
            let scene = scene.clone();
            let first: Hook = Arc::new(move || {
                let scene = scene.upgrade().unwrap();
                let has_image = scene
                    .copy()
                    .is_some_and(|it| it.fence_of_clients().is_some());
                let between = has_image.then(|| between(scene));
                Box::pin(async move {
                    if let Some(between) = between {
                        between.await;
                    }
                })
            });
            let asked = WhenAsked {
                plane: plane.clone(),
                first,
            };
            let asked = channel_over(tonic::transport::Server::builder().add_service(asked));
            for (agent, plane) in [(&a, channel_to(plane.clone())), (&b, asked)] {
                let client = ClusterControlClient::new(plane);
                *agent.inner.control.lock().unwrap() = Some(client);
            }
            Self {
                dir,
                plane: channel_to(plane),
                clock,
                a,
                a_addr,
                a_server: Mutex::new(Some(server)),
                b,
            }
        });
        scene.a.register().await.unwrap();
        scene.b.register().await.unwrap();
        scene
    }

    /// `a` compacts the shard and tells the plane.
    async fn begin_a_new_log(&self) {
        self.compact().await;
        assert_eq!(self.a.report_all().await, Ok(1));
    }

    async fn compact(&self) {
        let primary = NodeServiceClient::connect(self.a_addr.clone()).await;
        let mut primary = primary.unwrap();
        let compacted = primary.compact_shard(CompactShardRequest::default());
        compacted.await.unwrap();
    }

    fn copy(&self) -> Option<NodeServiceImpl> {
        self.b.served("s0").map(|shard| shard.node)
    }

    /// Both nodes do what there is to do until the plan has nothing left.
    async fn is_copied(&self) {
        for _ in 0..5 {
            self.a.report_all().await.unwrap();
            let _ = self.b.run_once().await;
            let plan = self.plan().await;
            if plan.actions.is_empty() && plan.replicas.len() == 2 {
                return;
            }
        }
        panic!("the copy is still to be made: {:?}", self.plan().await);
    }

    async fn plan(&self) -> ClusterPlan {
        let mut control = ClusterControlClient::new(self.plane.clone());
        let plan = control.get_cluster_plan(GetClusterPlanRequest::default());
        plan.await.unwrap().into_inner()
    }

    /// `a` answers nobody any more, and the plane takes it for lost.
    async fn lose_a(&self) {
        self.stop_a().await;
        lose(&self.clock, &self.a, &[&self.b]).await;
    }

    async fn stop_a(&self) {
        let server = self.a_server.lock().unwrap().take();
        if let Some(server) = server {
            server.abort();
            assert!(server.await.unwrap_err().is_cancelled());
        }
    }

    /// The plane has the copy of `b` as ready.
    async fn b_can_take_over(&self) {
        let plan = self.plan().await;
        let copy = plan.replicas.iter().find(|it| it.node_id == "b");
        assert!(copy.unwrap().ready, "{plan:?}");
    }

    /// `b` is the primary, the route leads there, and it takes a write on top
    /// of `texts` once it knows.
    async fn b_has_taken_over(&self, texts: &[&str]) {
        let copy = self.copy().unwrap();
        assert_eq!(copy.fence_of_clients(), None);
        assert_eq!(texts_of(&copy).await, texts);
        self.b.report_all().await.unwrap();
        let plan = self.plan().await;
        let b = plan.replicas.iter().find(|it| it.node_id == "b").unwrap();
        assert!(b.ready && b.role() == ShardReplicaRole::Primary, "{plan:?}");
        assert_eq!(b.generation, self.b.placed("s0").unwrap().source_generation);
        assert_eq!(plan.topology[0].addr, b.addr);
        self.b.settle_moves(&plan).await.unwrap();
        add(&b.addr, ["one after", "two after"]).await;
        assert_eq!(texts_of(&copy).await.len(), texts.len() + 2);
    }

    fn end(&self) {
        self.a.stop();
        self.b.stop();
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

/// Delete the rows of [`FIRST`] from the shard at `addr`, which has no others,
/// and compact it, so it holds no row at all.
async fn emptied(addr: &str) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    let request = DeleteDocumentsRequest {
        doc_ids: vec![0, 1],
        ..Default::default()
    };
    let deleted = client.delete_documents(request).await.unwrap();
    assert_eq!(deleted.into_inner().deleted, 2);
    client
        .compact_shard(CompactShardRequest::default())
        .await
        .unwrap();
}

/// The texts beside those of [`filled`], all of which have to be there. They
/// are sorted, because a compaction numbers the rows anew.
async fn texts_of(node: &NodeServiceImpl) -> Vec<String> {
    let documents = documents_of(node).await.into_iter().map(|it| it.text);
    let (filled, mut others): (Vec<_>, Vec<_>) =
        documents.partition(|text| text.ends_with("of the cases"));
    assert_eq!(filled.len() as u64, ROWS);
    others.sort();
    others
}

/// What a client gets that writes to the copy of `b` meanwhile.
async fn refused_by_the_copy(scene: &Scene) {
    let addr = scene.b.shard_addr("s0").unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let document = AddDocumentsRequest {
        text: "for the old image".into(),
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    };
    let request = keyed(vec![document], &[b"for the old image".to_vec()]);
    let refused = client.add_documents(request).await.unwrap_err();
    assert!(refused.message().contains("another image"), "{refused}");
}

/// Rows that the primary takes after the image was made come with its log.
#[tokio::test]
async fn a_ready_copy_gets_another_image_and_what_came_since() {
    let scene = Scene::new("next-image", |scene| async move {
        add(&scene.a_addr, LATER).await;
        refused_by_the_copy(&scene).await;
        scene.b_can_take_over().await;
    })
    .await;
    scene.is_copied().await;
    let placed = scene.b.placed("s0").unwrap();
    assert!(placed.installed && placed.ready && placed.generation_before.is_none());
    assert_eq!(scene.b.inner.stats.installs.load(Ordering::Relaxed), 2);
    let copy = scene.copy().unwrap();
    assert_eq!(copy.fence_of_clients(), None);
    let mut all = [FIRST, LATER].concat();
    all.sort();
    assert_eq!(texts_of(&copy).await, all);
    scene.end();
}

/// The copy of a primary whose last two documents have no vector. It says at
/// every try which rows it waits for, and goes on being one that can take over.
async fn waiting(tag: &str) -> Arc<Scene> {
    let scene = Scene::new(tag, |scene| async move {
        add_documents(&scene.a_addr, LATER).await;
    })
    .await;
    let first = ROWS + FIRST.len() as u64;
    let waits = format!(
        "a document of shard \"s0\" has no vector yet (rows {first} to {})",
        first + 1
    );
    for _ in 0..2 {
        let told = scene.b.run_once().await.unwrap_err();
        assert!(told.contains("still 2 clocks behind"), "{told}");
        assert!(told.contains(&waits), "{told}");
        scene.b_can_take_over().await;
        assert_eq!(texts_of(&scene.copy().unwrap()).await, FIRST);
    }
    scene
}

async fn has_all_rows(scene: Arc<Scene>) {
    scene.is_copied().await;
    let mut all = [FIRST, LATER].concat();
    all.sort();
    assert_eq!(texts_of(&scene.copy().unwrap()).await, all);
    scene.end();
}

#[tokio::test]
async fn a_copy_names_the_rows_that_wait_for_their_vectors() {
    let scene = waiting("waits-for-vectors").await;
    add_vectors(&scene.a_addr, LATER).await;
    has_all_rows(scene).await;
}

/// The client never sends them, and somebody deletes the documents.
#[tokio::test]
async fn deleting_the_last_documents_ends_the_waiting_of_a_copy() {
    let scene = waiting("vectors-never-come").await;
    let mut primary = NodeServiceClient::connect(scene.a_addr.clone())
        .await
        .unwrap();
    let first = ROWS + FIRST.len() as u64;
    let request = DeleteDocumentsRequest {
        doc_ids: (first..first + LATER.len() as u64).collect(),
        ..Default::default()
    };
    primary.delete_documents(request).await.unwrap();
    scene.a.report_all().await.unwrap();
    scene.b.run_once().await.unwrap();
    assert_eq!(texts_of(&scene.copy().unwrap()).await, FIRST);
    scene.end();
}

/// `a` is lost right after the image has gone over the copy. The rows that only
/// `a` ever had are lost with it, and no other one.
#[tokio::test]
async fn a_copy_with_a_new_image_takes_over_from_its_source() {
    let scene = Scene::new("lost-after-the-swap", |scene| async move {
        add(&scene.a_addr, LATER).await;
        scene.stop_a().await;
    })
    .await;
    let generation = scene.b.placed("s0").unwrap().source_generation;
    scene.b.run_once().await.unwrap_err();
    let placed = scene.b.placed("s0").unwrap();
    assert!(placed.installed && placed.ready);
    assert!(placed.source_generation > generation);
    // No search is to go to it for the rows that it lacks.
    scene.b.report_all().await.unwrap();
    let plan = scene.plan().await;
    let copy = plan.replicas.iter().find(|it| it.node_id == "b").unwrap();
    assert_eq!((copy.ready, copy.generation), (true, generation));
    scene.lose_a().await;
    scene.b_has_taken_over(&FIRST).await;
    scene.end();
}

/// `a` is lost before the image has come from there.
#[tokio::test]
async fn a_copy_whose_next_image_never_comes_takes_over() {
    let scene = Scene::new("lost-before-the-image", |_| async { unreachable!() }).await;
    scene.stop_a().await;
    for _ in 0..2 {
        let failed = scene.b.run_once().await.unwrap_err();
        assert!(failed.contains("install from"), "{failed}");
        scene.b.report_all().await.unwrap();
        scene.b_can_take_over().await;
    }
    scene.lose_a().await;
    scene.b_has_taken_over(&FIRST).await;
    scene.end();
}

/// `b` becomes the primary while the image is on its way.
#[tokio::test]
async fn no_image_goes_over_a_copy_that_has_just_taken_over() {
    let scene = Scene::new("promoted", |scene| async move {
        refused_by_the_copy(&scene).await;
        scene.lose_a().await;
    })
    .await;
    let failed = scene.b.run_once().await.unwrap_err();
    assert!(failed.contains("has become the primary"), "{failed}");
    assert_eq!(scene.b.inner.stats.installs.load(Ordering::Relaxed), 1);
    scene.b_has_taken_over(&FIRST).await;
    scene.end();
}

/// The log of `a` starts anew once more while the image is on its way, so the
/// plane plans another copy in place of this one.
#[tokio::test]
async fn no_image_goes_over_a_ready_copy_once_the_plane_wants_another() {
    let scene = Scene::new("taken-back", |scene| async move {
        if scene.b.inner.stats.installs.load(Ordering::Relaxed) > 1 {
            return;
        }
        scene.begin_a_new_log().await;
    })
    .await;
    let before = scene.b.placed("s0").unwrap();
    let failed = scene.b.run_once().await.unwrap_err();
    assert!(failed.contains("has taken action"), "{failed}");
    assert_eq!(scene.b.inner.stats.installs.load(Ordering::Relaxed), 1);
    let after = scene.b.placed("s0").unwrap();
    // Its log goes on from nowhere, so it can take no shard over for now.
    let kept = PlacedShard {
        asks_to_close_for: 0,
        ..before
    };
    assert_eq!(after, kept);
    assert_eq!(texts_of(&scene.copy().unwrap()).await, FIRST);
    scene.end();
}

/// Without an answer nobody knows whether `b` is the primary by now.
#[tokio::test]
async fn no_image_goes_over_a_ready_copy_that_the_plane_says_nothing_about() {
    let scene = Scene::new("no-answer", |_| async { unreachable!() }).await;
    let plan = scene.plan().await;
    let nobody = crate::http2::dialing(
        tonic::transport::Endpoint::from_static("http://127.0.0.1:1"),
        crate::http2::Keepalive::default().timeout,
    );
    *scene.b.inner.control.lock().unwrap() = Some(ClusterControlClient::new(nobody));
    let before = scene.b.placed("s0").unwrap();
    let failed = scene.b.execute_copy(&plan.actions[0], &plan).await;
    failed.unwrap_err();
    let copy = scene.copy().unwrap();
    assert_eq!(copy.fence_of_clients(), None);
    let after = scene.b.placed("s0").unwrap();
    assert_eq!(after.source_generation, before.source_generation);
    assert!(after.installed && after.ready);
    assert_eq!(texts_of(&copy).await, FIRST);
    let left = generation_beside(&copy);
    assert!(!left.exists(), "{}", left.display());
    scene.end();
}

/// The disk of `b` fails while the image goes over the copy.
#[tokio::test]
async fn a_copy_whose_install_fails_half_way_can_take_over() {
    let scene = Scene::new("half-way", |scene| async move {
        let copy = scene.copy().unwrap();
        let logs = crate::wal::wal_dir(copy.config().index_path.as_ref().unwrap());
        let (last, _) = crate::wal::latest_gen(&logs).unwrap().unwrap();
        let in_the_way = crate::wal::gen_dir(&logs, last + 1);
        std::fs::create_dir_all(in_the_way.join("not a log")).unwrap();
    })
    .await;
    let failed = scene.b.run_once().await.unwrap_err();
    assert!(failed.contains("install from"), "{failed}");
    let placed = scene.b.placed("s0").unwrap();
    assert_eq!((placed.installed, placed.ready), (false, true));
    scene.b.report_all().await.unwrap();
    scene.b_can_take_over().await;
    assert_eq!(texts_of(&scene.copy().unwrap()).await, FIRST);
    scene.end();
}

/// Where an image waits for its place.
fn generation_beside(node: &NodeServiceImpl) -> std::path::PathBuf {
    let mut path = node.config().index_path.clone().unwrap().into_os_string();
    path.push(".snap-tmp");
    path.into()
}

/// The node has stopped while an image went over the copy. It has one of the
/// two as a whole, so it can take over, and nobody knows from where its log
/// goes on, so it takes an image again.
#[tokio::test]
async fn a_copy_whose_install_was_interrupted_can_take_over_and_starts_again() {
    let scene = Scene::new("interrupted", |_| async {}).await;
    let stopped = |placed: &mut PlacedShard| placed.installed = false;
    scene.b.update_placed("s0", stopped).unwrap();
    scene.b.report_all().await.unwrap();
    scene.b_can_take_over().await;
    let plan = scene.plan().await;
    scene.b.follow_primaries(&plan).await.unwrap();
    scene.is_copied().await;
    assert_eq!(scene.b.inner.stats.installs.load(Ordering::Relaxed), 2);
    let placed = scene.b.placed("s0").unwrap();
    assert!(placed.installed && placed.generation_before.is_none());
    scene.end();
}

/// A split that stopped keeps clients out of its source. Another image goes over
/// that one under the fence that is up, and leaves it up.
#[tokio::test]
async fn a_fence_that_is_up_already_stays_up() {
    let scene = Scene::new("fenced-already", |_| async {}).await;
    let copy = scene.copy().unwrap();
    copy.fence_clients("a split goes on elsewhere".into());
    let plan = scene.plan().await;
    let copied = scene.b.execute_copy(&plan.actions[0], &plan).await;
    copied.unwrap();
    assert_eq!(scene.b.inner.stats.installs.load(Ordering::Relaxed), 2);
    let fence = copy.fence_of_clients();
    assert_eq!(fence.as_deref(), Some("a split goes on elsewhere"));
    scene.end();
}
