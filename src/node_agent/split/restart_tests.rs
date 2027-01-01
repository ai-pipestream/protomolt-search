//! A node that stops while its split has the fence up, or after the plane
//! took the children: the source takes no write that no child gets.

use std::sync::Arc;

use super::super::unfinished_tests::{recorded, Plane};
use super::fence::assert_fenced;
use super::open_row::{add_document, add_vector, Client};
use super::*;

/// Where the node has the source from.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Home {
    Configuration,
    Placed,
}

/// What of the retirement is still to do when the node stops.
#[derive(Clone, Copy, Debug)]
enum Missing {
    EveryStep,
    SecondChild,
    Marker,
    Record,
}

/// The node as its start leaves it: serving what it has, before the control
/// plane has said a word.
pub(super) struct Running {
    pub(super) agent: NodeAgent,
    /// The source of the split, if it is served.
    source: Option<String>,
    server: Option<Server>,
}

impl Running {
    /// Serve the source from `index` or from what the agent has placed.
    pub(super) async fn start(dir: &Path, home: Home, control_addr: &str) -> Self {
        let mut configured = Vec::new();
        let (mut source, mut server) = (None, None);
        if home == Home::Configuration {
            let config = shard_config(Some(dir.join("source")));
            let node = NodeServiceImpl::open(config, None).unwrap();
            let (addr, serving) = serve_node(node.clone()).await;
            (source, server) = (Some(addr.clone()), Some(serving));
            let range = Some((0, u64::MAX));
            configured.push(ServedShard::configured("s0", node, addr, range));
        }
        let agent = agent_with(dir, "a", control_addr, configured);
        agent.open_placed().await.unwrap();
        let source = source.or_else(|| agent.shard_addr("s0"));
        Self {
            agent,
            source,
            server,
        }
    }

    /// The process ends: nothing it had in memory is left.
    pub(super) async fn stop(self) {
        end(self.agent).await;
        if let Some(server) = self.server {
            server.abort();
            assert!(server.await.unwrap_err().is_cancelled());
        }
    }

    pub(super) async fn client(&self) -> Client {
        let addr = self.source.clone().expect("the source is served");
        NodeServiceClient::connect(addr).await.unwrap()
    }

    pub(super) async fn write_to_source(&self) -> Result<(), tonic::Status> {
        add_vector(&mut self.client().await, ROWS + 1).await
    }

    /// These tests run no plane: stand in for it where the source has to take a
    /// write after a compaction and a restart.
    pub(super) fn plane_heard_of_the_source(&self) {
        if let Some(source) = self.agent.served("s0") {
            source.node.stand_in_for_the_plane();
        }
    }

    pub(super) async fn assert_source_is_closed(&self, when: &str) {
        let answer = self.write_to_source().await;
        let refused = answer.expect_err(when);
        assert!(refused.message().contains("s0-0 and s0-1"), "{refused}");
        assert_fenced(Err::<(), _>(refused), when);
    }
}

/// Where the agent of the unnamed collection has what it placed.
pub(super) fn place_of(dir: &Path, shard_id: &str) -> PathBuf {
    dir.join("data/unnamed/shards").join(shard_id)
}

/// The source with its rows on disk, and nothing that serves it.
pub(super) async fn stored_source(dir: &Path, home: Home) {
    let place = place_of(dir, "s0");
    let index = match home {
        Home::Configuration => dir.join("source"),
        Home::Placed => place.join("shard"),
    };
    std::fs::create_dir_all(index.parent().unwrap()).unwrap();
    let (_node, _addr, server) = filled(index).await;
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    if home == Home::Placed {
        let record = PlacedShard {
            shard_id: "s0".to_string(),
            slot_limit: Some(MEBI),
            hash_hi: u64::MAX,
            installed: true,
            ready: true,
            leads: true,
            open: true,
            completed_action: 9,
            ..Default::default()
        };
        record.write(&place).unwrap();
    }
}

/// The node of a planned split: one tick away from its end. The last row is
/// newer than the flush that the children are built from, so the tail brings
/// it.
pub(super) async fn before_the_split(dir: &Path, home: Home, plane: &mut Plane) -> Running {
    stored_source(dir, home).await;
    let running = Running::start(dir, home, &plane.addr).await;
    running.agent.register().await.unwrap();
    assert_eq!(running.agent.report_all().await, Ok(1));
    if home == Home::Placed {
        // A placed copy the plane never saw reports as a replica, and with
        // no primary on record the plane promotes nothing by itself.
        plane.force_primary("s0", "a").await;
        running.agent.renew().await.unwrap();
    }
    let plan = plane.reconcile().await;
    assert_eq!(plan.actions.len(), 1, "the split of the source");
    let mut client = running.client().await;
    add_document(&mut client, ROWS).await.unwrap();
    add_vector(&mut client, ROWS).await.unwrap();
    running
}

/// Run the split until the plane has taken the children, and no further than
/// `missing` says. Returns what kept it from going on.
async fn until_the_plane_took_the_children(running: &Running, missing: Missing) -> PathBuf {
    let root = running.agent.root().unwrap();
    // A directory in the way of a file's next version, or a file in the way
    // of a directory, makes that write fail.
    let in_the_way = match missing {
        Missing::EveryStep => root.join("shards/s0-0").join("placed.toml.tmp"),
        Missing::SecondChild => root.join("shards/s0-1").join("placed.toml.tmp"),
        Missing::Marker => root.join("retired"),
        Missing::Record => root.join("splits/s0").join("split.toml.tmp"),
    };
    let (as_file, path) = (matches!(missing, Missing::Marker), in_the_way.clone());
    running.agent.set_before_complete(Some(Arc::new(move || {
        match as_file {
            true => std::fs::write(&path, "").unwrap(),
            false => std::fs::create_dir(&path).unwrap(),
        }
        Box::pin(std::future::ready(()))
    })));
    let stopped = running
        .agent
        .run_once()
        .await
        .expect_err("it is in the way");
    let named = in_the_way.file_name().unwrap().to_str().unwrap();
    assert!(stopped.contains(named), "{missing:?}: {stopped}");
    running.agent.set_before_complete(None);
    in_the_way
}

fn out_of_the_way(path: &Path) {
    match path.is_dir() {
        true => std::fs::remove_dir(path).unwrap(),
        false => std::fs::remove_file(path).unwrap(),
    }
}

/// The children serve the rows of the source, and it is out of use.
async fn assert_the_split_is_over(running: &Running, plane: &mut Plane, home: Home) {
    let agent = &running.agent;
    assert_eq!(agent.shard_ids(), CHILDREN);
    for id in CHILDREN {
        let placed = agent.placed(id).unwrap();
        assert!(placed.ready, "{id}");
        assert_eq!((placed.completed_action, placed.split_action), (1, 0));
    }
    assert_eq!(agent.report_all().await, Ok(2));
    assert_the_children_are_routed(plane).await;
    match home {
        Home::Configuration => running.assert_source_is_closed("after the split").await,
        Home::Placed => {
            for left in ["shards/s0", "removed-by-agent/s0"] {
                assert!(!agent.root().unwrap().join(left).exists(), "{left}");
            }
        }
    }
}

/// Else the record closes a later shard with the name of the source.
fn assert_the_record_is_over(running: &Running, when: &str) {
    let record = SplitState::load(&running.agent.split_dir("s0").unwrap());
    assert!(record.unwrap().unwrap().completed, "{when}");
}

async fn assert_the_children_are_routed(plane: &mut Plane) {
    let plan = plane.reconcile().await;
    assert_eq!(recorded(&plan), CHILDREN.map(|child| (child, "a")));
    assert!(plan.replicas.iter().all(|child| child.ready));
    let rows: u64 = plan.replicas.iter().map(|child| child.rows).sum();
    assert_eq!((plan.topology.len(), rows), (2, ROWS + 1));
}

/// A client that knows the old topology writes to the source as soon as it is
/// served, and the plane has nothing left that would tell the node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_whose_children_the_plane_took_stays_closed_over_a_restart() {
    use Missing::*;
    for (home, missing) in [
        (Home::Configuration, EveryStep),
        (Home::Configuration, SecondChild),
        (Home::Configuration, Marker),
        (Home::Configuration, Record),
        (Home::Placed, EveryStep),
        (Home::Placed, SecondChild),
        (Home::Placed, Record),
    ] {
        let when = format!("{home:?}-{missing:?}");
        let dir = directory(&when);
        let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
        let running = before_the_split(&dir, home, &mut plane).await;
        let in_the_way = until_the_plane_took_the_children(&running, missing).await;
        running.stop().await;
        out_of_the_way(&in_the_way);

        let running = Running::start(&dir, home, &plane.addr).await;
        if running.source.is_some() {
            running.assert_source_is_closed(&when).await;
        }
        running.agent.register().await.unwrap();
        running.agent.run_once().await.unwrap();
        assert_the_split_is_over(&running, &mut plane, home).await;
        running.stop().await;

        let running = Running::start(&dir, home, &plane.addr).await;
        running.agent.register().await.unwrap();
        assert_the_split_is_over(&running, &mut plane, home).await;
        assert_the_record_is_over(&running, &when);
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The plane has the children and the node did not hear so. Until its next
/// tick the node reports nothing that takes them out of the routes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_whose_answer_was_lost_ends_on_the_next_tick() {
    for home in [Home::Configuration, Home::Placed] {
        let dir = directory(&format!("lost-answer-{home:?}"));
        let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
        let running = before_the_split(&dir, home, &mut plane).await;
        let in_the_way = until_the_plane_took_the_children(&running, Missing::EveryStep).await;
        out_of_the_way(&in_the_way);
        assert_eq!(running.agent.report_all().await, Ok(2));
        assert_the_children_are_routed(&mut plane).await;
        running.agent.run_once().await.unwrap();
        assert_the_split_is_over(&running, &mut plane, home).await;
        assert_the_record_is_over(&running, &format!("{home:?}"));
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The first tick of the worker is a whole interval away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_ends_its_split_before_the_first_report() {
    let dir = directory("first-report");
    let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
    let running = before_the_split(&dir, Home::Configuration, &mut plane).await;
    let in_the_way = until_the_plane_took_the_children(&running, Missing::EveryStep).await;
    running.stop().await;
    out_of_the_way(&in_the_way);

    let mut running = Running::start(&dir, Home::Configuration, &plane.addr).await;
    let (shutdown, down) = tokio::sync::watch::channel(false);
    let loops = running.agent.start(down).unwrap();
    let reports = &running.agent.stats().reports;
    while reports.load(std::sync::atomic::Ordering::Relaxed) < 2 {
        tokio::task::yield_now().await;
    }
    assert_eq!(running.agent.shard_ids(), CHILDREN);
    assert_the_children_are_routed(&mut plane).await;
    shutdown.send(true).unwrap();
    for running in loops {
        running.await.unwrap();
    }
    running.server.take().unwrap().abort();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Stop the split right before it asks the plane to take the children.
pub(super) async fn until_the_completion(running: &Running) {
    let reached = Arc::new(tokio::sync::Notify::new());
    let there = Arc::clone(&reached);
    running.agent.set_before_complete(Some(Arc::new(move || {
        there.notify_one();
        Box::pin(std::future::pending())
    })));
    let agent = running.agent.clone();
    let tick = tokio::spawn(async move { agent.run_once().await });
    reached.notified().await;
    tick.abort();
    assert!(tick.await.unwrap_err().is_cancelled());
    running.agent.set_before_complete(None);
}

/// The shard placed at `place` gets any free port at the next start.
fn give_another_port(place: &Path) {
    let mut placed = PlacedShard::load(place).unwrap().unwrap();
    placed.port = 0;
    placed.write(place).unwrap();
}

/// The node cannot know whether the plane heard it, so it asks before the
/// source takes a write again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_that_stops_with_its_fence_up_goes_on_behind_it() {
    for home in [Home::Configuration, Home::Placed] {
        let dir = directory(&format!("fence-up-{home:?}"));
        let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
        let running = before_the_split(&dir, home, &mut plane).await;
        until_the_completion(&running).await;
        running.stop().await;
        give_another_port(&place_of(&dir, CHILDREN[0]));

        let running = Running::start(&dir, home, &plane.addr).await;
        running.assert_source_is_closed("before the plane").await;
        running.agent.register().await.unwrap();
        running.agent.run_once().await.unwrap();
        assert_the_split_is_over(&running, &mut plane, home).await;
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The children report as primaries in their own logs before they take a row
/// from clients, as every copy that comes to lead does. The plane's record of
/// each places it in that log before the next report.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_children_report_their_own_logs_before_they_take_rows() {
    let dir = directory("children-report");
    let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
    let running = before_the_split(&dir, Home::Configuration, &mut plane).await;
    running.agent.run_once().await.unwrap();
    let plan = plane.reconcile().await;
    for id in CHILDREN {
        let addr = running.agent.shard_addr(id).unwrap();
        let mut child = NodeServiceClient::connect(addr).await.unwrap();
        let health = child.health(crate::pb::HealthRequest {}).await.unwrap();
        let record = plan.replicas.iter().find(|it| it.shard_id == id).unwrap();
        let at = record
            .log_position
            .as_ref()
            .expect("a child states its log");
        assert_eq!(at.log_id, health.into_inner().wal_log_id, "{id}");
    }
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}
