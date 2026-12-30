//! A copy that takes over reports its own log's place before clients write
//! to it, so a copy of it is seen to have its rows, and one that only followed
//! the old primary is not taken for as far along.

use super::closed_tests::over;
use super::lead_tests::two_copies;
use super::lifecycle_tests::channel_to;
use super::moves_tests::{Move, Writes};
use super::split::retry_tests::{add_rows, agent_with, directory};
use super::takeover_tests::texts_at;
use super::NodeAgent;
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::ReconcileClusterRequest;

/// Whether the copy of `s0` at `agent` holds a row with `text`.
async fn has(agent: &NodeAgent, text: &str) -> bool {
    let Some(addr) = agent.shard_addr("s0") else {
        return false;
    };
    texts_at(&addr).await.iter().any(|it| it.contains(text))
}

/// `a` leads, `c` and `d` have copies. `a` is lost, and the plane makes one of
/// `c` and `d` the primary, which takes a row. `e` copies it, and the new
/// primary is lost before it reports again (or after, with `reports`). The
/// plane promotes `e`, which has the row, and not the one that followed `a`.
async fn a_new_primary_lost_early_leaves_the_copy_made_of_it(reports: bool) {
    let it = Move::to_come(&format!("early-{reports}"), Writes::AsRouted, 4).await;
    it.c.set_before_complete(None);
    let dir = directory(&format!("earlyd-{reports}"));
    let [d, e] = ["d", "e"].map(|id| {
        let config = agent_with(&dir.join(id), id, "http://plane", Vec::new());
        over(it.plane.clone(), config.inner.config.clone())
    });
    d.register().await.unwrap();
    for _ in 0..3 {
        for node in [&it.a, &it.c, &d] {
            let _ = node.report_all().await;
            let _ = node.run_once().await;
        }
    }
    it.lose(&it.a).await;
    let lead = match it.primary().await.as_str() {
        "c" => it.c.clone(),
        _ => d.clone(),
    };
    lead.lead_once().await.unwrap();
    let row = "the confirmed one".to_string();
    add_rows(&lead.shard_addr("s0").unwrap(), std::slice::from_ref(&row))
        .await
        .unwrap();
    if reports {
        lead.report_all().await.unwrap();
    }
    e.register().await.unwrap();
    for _ in 0..3 {
        it.control()
            .reconcile_cluster(ReconcileClusterRequest::default())
            .await
            .unwrap();
        let _ = e.run_once().await;
    }
    assert!(has(&e, &row).await, "e did not copy the new primary");
    it.lose(&lead).await;
    let now = it.primary().await;
    let new = [&it.c, &d, &e].into_iter().find(|n| n.node_id() == now);
    let kept = match new {
        Some(new) => has(new, &row).await,
        None => false,
    };
    for node in [&it.a, &d, &e] {
        node.stop();
    }
    it.ended();
    assert!(kept, "{now:?} leads without the row a client had confirmed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_primary_lost_before_its_first_report_leaves_the_copy_made_of_it() {
    a_new_primary_lost_early_leaves_the_copy_made_of_it(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_primary_lost_after_a_report_leaves_the_copy_made_of_it() {
    a_new_primary_lost_early_leaves_the_copy_made_of_it(true).await;
}

/// `c` is made the primary while the plane does not answer it. It takes no row
/// until the plane has heard where its log stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_takes_no_rows_before_the_plane_hears_it_lead() {
    let it = two_copies("early-unheard").await;
    it.lose(&it.a).await;
    let plan = it.plan().await;
    let plane = it.c.inner.control.lock().unwrap().clone();
    let nowhere = tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
    *it.c.inner.control.lock().unwrap() = Some(ClusterControlClient::new(nowhere));
    let led = it.c.lead_by(&plan).await;
    assert!(led.is_err(), "c led unheard");
    let addr = it.c.shard_addr("s0").unwrap();
    assert!(
        add_rows(&addr, &["unheard".into()]).await.is_err(),
        "c took a row unheard"
    );
    *it.c.inner.control.lock().unwrap() = plane;
    it.c.lead_once().await.unwrap();
    add_rows(&addr, &["heard".into()])
        .await
        .expect("c leads once heard");
    it.a.stop();
    it.ended();
}

/// A plane in memory for `agent` alone, which hears the report a copy sends
/// before it leads.
pub(super) fn with_a_plane(agent: &NodeAgent) {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let plane = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
    *agent.inner.control.lock().unwrap() = Some(ClusterControlClient::new(plane));
}
