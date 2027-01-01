//! The first client write to a primary that took the shard over waits for the
//! plane to hear that the log takes records again. A node lost at any point of
//! that leaves no confirmed row behind a promoted copy.

use std::sync::Arc;
use std::time::Instant;

use super::closed_tests::over;
use super::lead_tests::{started_again, two_copies};
use super::moves_tests::{lose, Move, Writes};
use super::split::retry_tests::{add_rows, agent_with, directory};
use super::NodeAgent;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{CompactShardRequest, DeleteDocumentsRequest, ReconcileClusterRequest};

/// `a` leads, `c` and `d` have copies; `a` is emptied and the shard moves to one
/// of `c` and `d`, which reports its log quiet. The new primary and the other.
async fn moved(tag: &str) -> (Arc<Move>, NodeAgent, NodeAgent, NodeAgent) {
    let it = Move::to_come(tag, Writes::AsRouted, 3).await;
    it.c.set_before_complete(None);
    let dir = directory(&format!("{tag}d"));
    let config = agent_with(&dir, "d", "http://plane", Vec::new());
    let d = over(it.plane.clone(), config.inner.config.clone());
    d.register().await.unwrap();
    for _ in 0..4 {
        for node in [&it.a, &it.c, &d] {
            let _ = node.report_all().await;
            let _ = node.run_once().await;
        }
    }
    it.empty_a().await;
    let mut now = it.primary().await;
    'moved: for _ in 0..12 {
        let reconcile = ReconcileClusterRequest::default();
        it.control().reconcile_cluster(reconcile).await.unwrap();
        for node in [&it.c, &d, &it.a] {
            let _ = node.run_once().await;
            now = it.primary().await;
            if now != "a" {
                break 'moved;
            }
        }
    }
    let (lead, other) = match now.as_str() {
        "c" => (it.c.clone(), d.clone()),
        "d" => (d.clone(), it.c.clone()),
        _ => panic!("the shard did not move"),
    };
    let _ = lead.report_all().await;
    (it, d, lead, other)
}

/// After the loss of `lead`, with `other` still there: the primary.
async fn after_the_loss(it: &Move, d: &NodeAgent, lead: &NodeAgent, other: &NodeAgent) -> String {
    lose(&it.record_of_the_plane, lead, &[other]).await;
    let reconcile = ReconcileClusterRequest::default();
    it.control().reconcile_cluster(reconcile).await.unwrap();
    let now = it.primary().await;
    for node in [&it.a, d] {
        node.stop();
    }
    it.ended();
    now
}

/// With no write since its quiet report, the new primary's loss lets the other
/// copy take over: the test below would pass without the barrier otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_primary_that_took_no_write_is_replaced() {
    let (it, d, lead, other) = moved("first-none").await;
    let now = after_the_loss(&it, &d, &lead, &other).await;
    assert_eq!(now, other.node_id());
}

/// The node is lost after the plane has kept that the log takes records, and
/// before the write is stored: the shard waits, as after a write, and nothing
/// a client was told of is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_lost_between_the_report_and_the_write_is_not_replaced() {
    let (it, d, lead, other) = moved("first-between").await;
    let node = lead.shards()["s0"].node.clone();
    node.tell_before_a_write().await.unwrap();
    let now = after_the_loss(&it, &d, &lead, &other).await;
    assert_eq!(
        now,
        lead.node_id(),
        "the plane went by a quiet it no longer has"
    );
}

/// The new primary starts again before its first client write: it asks again,
/// and its loss after that write leaves the shard with it. The first write
/// costs one report to the plane, and those after it nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_primary_that_starts_again_tells_the_plane_before_its_first_write() {
    let (it, d, lead, other) = moved("first-restart").await;
    let lead = started_again(&it, &lead).await;
    lead.register().await.unwrap();
    let addr = lead.shard_addr("s0").unwrap();
    let started = Instant::now();
    add_rows(&addr, &["the first".into()]).await.unwrap();
    let first = started.elapsed();
    let started = Instant::now();
    for it in 0..10 {
        add_rows(&addr, &[format!("later {it}")]).await.unwrap();
    }
    let later = started.elapsed() / 10;
    eprintln!("first write after a takeover: {first:?}; each later write: {later:?}");
    let now = after_the_loss(&it, &d, &lead, &other).await;
    lead.stop();
    assert_eq!(now, lead.node_id(), "{now:?} leads without a confirmed row");
}

async fn compact(addr: &str) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let request = CompactShardRequest::default();
    client.compact_shard(request).await.unwrap();
}

/// Clients delete three rows of `a` and write two more.
async fn deletes_and_writes(addr: &str) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let removal = DeleteDocumentsRequest {
        doc_ids: vec![0, 1, 2],
        ..Default::default()
    };
    client.delete_documents(removal).await.unwrap();
    let rows = ["confirmed one".to_string(), "confirmed two".to_string()];
    add_rows(addr, &rows).await.unwrap();
}

/// What `a` does between two reports.
#[derive(Clone, Copy)]
enum Step {
    /// Clients delete three rows and write two.
    Changes,
    /// Clients write two rows.
    Writes,
    Compacts,
}

/// `a` leads and `c` follows, and takes nothing more from `a` while `a` goes on:
/// when `restarts`, `a` starts again and reports first; then it takes `steps`. It
/// reports and is lost. `c` lacks rows that clients were told of, so the shard
/// stays with `a`: a compaction of a log that was not quiet is no takeover.
async fn compacts_after_changes(tag: &str, restarts: bool, steps: &[Step]) {
    let it = two_copies(tag).await;
    let mut again = None;
    if restarts {
        let a = started_again(&it, &it.a).await;
        a.register().await.unwrap();
        a.lead_once().await.unwrap();
        a.report_all().await.unwrap();
        again = Some(a);
    }
    let a = again.as_ref().unwrap_or(&it.a);
    let addr = a.shard_addr("s0").unwrap();
    for (at, step) in steps.iter().enumerate() {
        match step {
            Step::Changes => deletes_and_writes(&addr).await,
            Step::Writes => {
                let rows = [format!("written {at}"), format!("written {at} too")];
                add_rows(&addr, &rows).await.unwrap();
            }
            Step::Compacts => compact(&addr).await,
        }
    }
    a.report_all().await.unwrap();
    lose(&it.record_of_the_plane, a, &[&it.c]).await;
    let reconcile = ReconcileClusterRequest::default();
    it.control().reconcile_cluster(reconcile).await.unwrap();
    let now = it.primary().await;
    a.stop();
    it.a.stop();
    it.ended();
    assert_eq!(now, "a", "{tag}: c leads without the rows a confirmed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_that_starts_again_changes_and_compacts_is_not_replaced() {
    let steps = [Step::Changes, Step::Compacts];
    compacts_after_changes("loud-restart", true, &steps).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_that_compacts_twice_around_changes_is_not_replaced() {
    let steps = [Step::Writes, Step::Compacts, Step::Changes, Step::Compacts];
    compacts_after_changes("loud-twice", false, &steps).await;
}

/// A compaction, writes, then two compactions with nothing between them: the last
/// one is made from a log that had taken writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_that_compacts_then_writes_then_compacts_twice_is_not_replaced() {
    let steps = [Step::Compacts, Step::Writes, Step::Compacts, Step::Compacts];
    compacts_after_changes("loud-three", false, &steps).await;
}
