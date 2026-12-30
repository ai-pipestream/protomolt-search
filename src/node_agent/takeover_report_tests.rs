//! A copy that takes over reports its own log's place before clients write
//! to it, so a copy of it is seen to have its rows, and one that only followed
//! the old primary is not taken for as far along.

use super::closed_tests::over;
use super::host::node_health;
use super::lead_tests::{started_again, two_copies};
use super::lifecycle_tests::channel_to;
use super::moves_tests::{on_record_as_primary, Move, Writes};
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

/// `a` leads, `c` and `d` have copies, and `a` is to be emptied. One of them
/// gets the shard with the completion of its copy, takes a row that a client is
/// told of, and is lost before its next report. The other one followed `a` to
/// its end and lacks that row: it does not take over by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_primary_lost_before_its_next_report_is_not_replaced() {
    let it = Move::to_come("early-move", Writes::AsRouted, 3).await;
    it.c.set_before_complete(None);
    let dir = directory("earlymoved");
    let config = agent_with(&dir, "d", "http://plane", Vec::new());
    let d = over(it.plane.clone(), config.inner.config.clone());
    d.register().await.unwrap();
    for _ in 0..4 {
        for node in [&it.a, &it.c, &d] {
            let _ = node.report_all().await;
            let _ = node.run_once().await;
        }
    }
    let copies = it.plan().await.replicas;
    assert_eq!(copies.iter().filter(|it| it.ready).count(), 3, "{copies:?}");
    it.empty_a().await;
    let mut lead = None;
    'moved: for _ in 0..12 {
        let reconcile = ReconcileClusterRequest::default();
        it.control().reconcile_cluster(reconcile).await.unwrap();
        for node in [&it.c, &d, &it.a] {
            let _ = node.run_once().await;
            let now = it.primary().await;
            if now != "a" {
                lead = Some(if now == "c" { it.c.clone() } else { d.clone() });
                break 'moved;
            }
        }
    }
    let lead = lead.expect("the shard did not move");
    let row = "the confirmed one".to_string();
    add_rows(&lead.shard_addr("s0").unwrap(), std::slice::from_ref(&row))
        .await
        .unwrap();
    assert!(has(&lead, &row).await);
    it.lose(&lead).await;
    let now = it.primary().await;
    for node in [&it.a, &d] {
        node.stop();
    }
    it.ended();
    assert_eq!(
        now,
        lead.node_id(),
        "{now:?} leads without the row a client had confirmed"
    );
}

/// `a` leads, `c` and `d` have copies. `a` is lost with a row that neither
/// has, and an operator forces `c` to be the primary. `c` takes a row and is lost before its next report: `d`,
/// which followed `a`, does not take over by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forced_primary_lost_before_its_next_report_is_not_replaced() {
    let it = Move::to_come("early-forced", Writes::AsRouted, 3).await;
    it.c.set_before_complete(None);
    let dir = directory("earlyforced");
    let config = agent_with(&dir, "d", "http://plane", Vec::new());
    let d = over(it.plane.clone(), config.inner.config.clone());
    d.register().await.unwrap();
    for _ in 0..4 {
        for node in [&it.a, &it.c, &d] {
            let _ = node.report_all().await;
            let _ = node.run_once().await;
        }
    }
    let copies = it.plan().await.replicas;
    assert_eq!(copies.iter().filter(|it| it.ready).count(), 3, "{copies:?}");
    // A row that only `a` has, so the plane promotes nobody by itself.
    add_rows(&it.a.shard_addr("s0").unwrap(), &["only a's".into()])
        .await
        .unwrap();
    it.a.report_all().await.unwrap();
    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "a");
    on_record_as_primary(&mut it.control(), "s0", "c").await;
    it.c.lead_once().await.unwrap();
    let row = "the confirmed one".to_string();
    add_rows(&it.c.shard_addr("s0").unwrap(), std::slice::from_ref(&row))
        .await
        .unwrap();
    it.lose(&it.c).await;
    let now = it.primary().await;
    d.stop();
    it.ended();
    assert_eq!(
        now, "c",
        "{now:?} leads without the row a client had confirmed"
    );
}

/// A primary that starts again states the position it last reported until it
/// writes, so it owes the plane no report before it takes rows: they continue
/// its log.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_primary_states_its_last_position_until_it_writes() {
    let it = two_copies("restart-position").await;
    let at = |health: &crate::pb::HealthResponse| {
        (
            health.wal_log_id.clone(),
            health.wal_generation,
            health.wal_high_watermark,
        )
    };
    let addr = it.a.shard_addr("s0").unwrap();
    let before = at(&node_health(&addr, it.a.keepalive()).await.unwrap());
    let a = started_again(&it, &it.a).await;
    let addr = a.shard_addr("s0").unwrap();
    let after = at(&node_health(&addr, a.keepalive()).await.unwrap());
    assert_eq!(before, after);
    a.stop();
    it.ended();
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
