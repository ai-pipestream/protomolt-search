//! A copy that takes over reports its own log's place before clients write
//! to it, so a copy of it is seen to have its rows, and one that only followed
//! the old primary is not taken for as far along.

use super::closed_tests::over;
use super::host::node_health;
use super::lead_tests::{started_again, two_copies};
use super::lifecycle_tests::channel_to;
use super::moves_tests::{lose, on_record_as_primary, Move, Writes};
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
    // The other copies keep their leases, so one of them can be promoted.
    let others: Vec<&NodeAgent> = [&it.c, &d, &e]
        .into_iter()
        .filter(|node| node.node_id() != lead.node_id())
        .collect();
    lose(&it.record_of_the_plane, &lead, &others).await;
    let now = it.primary().await;
    let new = [&it.c, &d, &e].into_iter().find(|n| n.node_id() == now);
    let kept = match new {
        Some(new) => now != lead.node_id() && has(new, &row).await,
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
    // The other copy keeps its lease, so it could be promoted.
    let other = if lead.node_id() == "c" { &d } else { &it.c };
    lose(&it.record_of_the_plane, &lead, &[other]).await;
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
    // `c` and `d` keep their leases through both losses, so `d` could be
    // promoted at the second.
    lose(&it.record_of_the_plane, &it.a, &[&it.c, &d]).await;
    assert_eq!(it.primary().await, "a");
    on_record_as_primary(&mut it.control(), "s0", "c").await;
    it.c.lead_once().await.unwrap();
    let row = "the confirmed one".to_string();
    add_rows(&it.c.shard_addr("s0").unwrap(), std::slice::from_ref(&row))
        .await
        .unwrap();
    lose(&it.record_of_the_plane, &it.c, &[&d]).await;
    let now = it.primary().await;
    d.stop();
    it.ended();
    assert_eq!(
        now, "c",
        "{now:?} leads without the row a client had confirmed"
    );
}

/// A primary that starts again and registers lets clients in by its record,
/// before it hears the plan, and its first row goes under a new identity. Its
/// health states the identity before, and so does the report of a copy that has
/// read that row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_past_a_restart_states_the_identity_before_it() {
    let it = two_copies("restart-identity").await;
    let addr = it.a.shard_addr("s0").unwrap();
    let before = node_health(&addr, it.a.keepalive()).await.unwrap();
    let a = started_again(&it, &it.a).await;
    a.register().await.unwrap();
    let addr = a.shard_addr("s0").unwrap();
    add_rows(&addr, &["after the restart".to_string()])
        .await
        .unwrap();
    let after = node_health(&addr, a.keepalive()).await.unwrap();
    assert_ne!(after.wal_log_id, before.wal_log_id);
    let earlier = crate::pb::LogEnd {
        log_id: before.wal_log_id.clone(),
        end_clock: before.wal_high_watermark,
    };
    assert_eq!(after.wal_earlier_logs.last(), Some(&earlier));
    it.c.run_once().await.unwrap();
    it.c.report_all().await.unwrap();
    let plan = it.plan().await;
    let record = plan.replicas.iter().find(|it| it.node_id == "c").unwrap();
    let at = record.log_position.as_ref().unwrap();
    assert_eq!(
        (&at.log_id, at.earlier.last()),
        (&after.wal_log_id, Some(&earlier))
    );
    a.stop();
    it.ended();
}

/// How `a` is lost after `copier` has its row.
#[derive(Clone, Copy, PartialEq)]
enum Loss {
    /// `c` and `d` renew their leases.
    PrimaryOnly,
    /// Only `c` renews: `d` is lost with `a`.
    PrimaryAndD,
}

/// `a` leads, `c` and `d` have level copies. With `restart`, `a` starts again
/// and leads. It takes a row that its client is told of, `copier` copies that
/// row and reports, and `a` is lost before its next report, with `d` as `loss`
/// says. The copy with the row takes over, not the other one: at once when its
/// node is there, and once it is back when it was lost with `a`.
async fn the_copy_with_a_row_of_a_lost_primary_takes_over(
    tag: &str,
    restart: bool,
    copier: &str,
    loss: Loss,
) {
    let it = Move::to_come(tag, Writes::AsRouted, 3).await;
    it.c.set_before_complete(None);
    let dir = directory(&format!("{tag}-d"));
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
    let a = match restart {
        true => started_again(&it, &it.a).await,
        false => it.a.clone(),
    };
    a.register().await.unwrap();
    a.report_all().await.unwrap();
    let row = "the confirmed one".to_string();
    add_rows(&a.shard_addr("s0").unwrap(), std::slice::from_ref(&row))
        .await
        .unwrap();
    let copier = if copier == "c" {
        it.c.clone()
    } else {
        d.clone()
    };
    copier.run_once().await.unwrap();
    copier.report_all().await.unwrap();
    assert!(
        has(&copier, &row).await,
        "{tag}: the copy did not get the row"
    );
    let now = match loss {
        Loss::PrimaryOnly => {
            lose(&it.record_of_the_plane, &a, &[&it.c, &d]).await;
            it.primary().await
        }
        Loss::PrimaryAndD => {
            it.lose(&a).await;
            d_comes_back(&it, &d, tag, copier.node_id() == "d").await
        }
    };
    if restart {
        a.stop();
    }
    for node in [&it.a, &d] {
        node.stop();
    }
    it.ended();
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        now,
        copier.node_id(),
        "{tag}: {now:?} leads without the row"
    );
}

/// `d` was lost with the primary. With the row (`has_row`), it holds the
/// takeover back until it is back and reports; without, `c` takes over at
/// once. The primary after that.
async fn d_comes_back(it: &Move, d: &NodeAgent, tag: &str, has_row: bool) -> String {
    let plan = it.plan().await;
    let refused = plan.refused_actions.iter().find(|it| {
        it.kind == crate::pb::PlacementActionKind::PromoteReplica as i32
            && it.reason.contains("the copy on node \"d\", expired at")
    });
    assert_eq!(refused.is_some(), has_row, "{tag}: {plan:?}");
    if !has_row {
        return it.primary().await;
    }
    assert_eq!(it.primary().await, "a", "{tag}");
    d.register().await.unwrap();
    d.report_all().await.unwrap();
    it.reconcile().await;
    it.primary().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn after_a_restart_the_copy_with_the_row_takes_over() {
    for copier in ["c", "d"] {
        let tag = format!("restart-row-{copier}");
        let loss = Loss::PrimaryOnly;
        the_copy_with_a_row_of_a_lost_primary_takes_over(&tag, true, copier, loss).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_a_restart_the_copy_with_the_row_takes_over() {
    for copier in ["c", "d"] {
        let tag = format!("steady-row-{copier}");
        let loss = Loss::PrimaryOnly;
        the_copy_with_a_row_of_a_lost_primary_takes_over(&tag, false, copier, loss).await;
    }
}

/// The copy with the row is lost with the primary: no copy takes over until
/// it is back, and then it does. When the lost one lacks the row, the other
/// takes over at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_lost_with_the_row_takes_over_once_it_is_back() {
    for (restart, copier) in [(false, "d"), (true, "d"), (false, "c")] {
        let tag = format!("lost-row-{restart}-{copier}");
        let loss = Loss::PrimaryAndD;
        the_copy_with_a_row_of_a_lost_primary_takes_over(&tag, restart, copier, loss).await;
    }
}

/// `c` is made the primary while the plane does not answer it. It takes no row
/// until the plane has heard where its log stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_takes_no_rows_before_the_plane_hears_it_lead() {
    let it = two_copies("early-unheard").await;
    it.lose(&it.a).await;
    let plan = it.plan().await;
    let plane = it.c.inner.control.lock().unwrap().clone();
    let nowhere = tonic::transport::Endpoint::from_static("http://127.0.0.1:9");
    let nowhere = crate::http2::dialing(nowhere, std::time::Duration::from_secs(5));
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

/// `c` was closed for a removal before it ever led, and the plane makes it the
/// primary. It opens again and leads, while a report with the plan from before
/// the promotion tries to get in between. The plane's record has `c` in its own
/// log after that, not in the one of `a`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_copy_that_opens_again_is_not_put_back_in_the_old_log() {
    use std::sync::{Arc, Mutex};
    let it = two_copies("reopened-turn").await;
    it.c.report_all().await.unwrap();
    let before = it.plan().await;
    let shard = it.c.served("s0").unwrap();
    it.c.close(&shard, 7).unwrap();
    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "c");
    let now = it.plan().await;
    let reported = Arc::new(Mutex::new(None));
    let (slot, c) = (Arc::clone(&reported), it.c.clone());
    it.c.set_at_point(
        super::TestPoint::BeforeTheReopenedLeads,
        Arc::new(move || {
            let (c, before) = (c.clone(), before.clone());
            let report = tokio::spawn(async move { c.report_shard_with("s0", &before).await });
            *slot.lock().unwrap() = Some(report);
            Box::pin(tokio::time::sleep(std::time::Duration::from_millis(100)))
        }),
    );
    it.c.lead_by(&now).await.unwrap();
    let report = reported.lock().unwrap().take();
    let _ = report.expect("the hook ran").await.unwrap();
    let c_addr = it.c.shard_addr("s0").unwrap();
    let own = node_health(&c_addr, it.c.keepalive());
    let own = own.await.unwrap().wal_log_id;
    let plan = it.plan().await;
    let c = plan.replicas.iter().find(|r| r.node_id == "c").unwrap();
    let at = c.log_position.as_ref().map(|p| p.log_id.clone());
    it.a.stop();
    it.ended();
    assert!(
        at.is_none_or(|at| at == own),
        "c is on record in another log"
    );
}

/// The copy that takes over names the log it followed in its own, up to where it
/// stood there, before its first report as the primary
/// (`HealthResponse.wal_took_in`), and its agent's report brings that to the
/// plane.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_takes_over_names_the_log_it_followed() {
    let it = Move::to_come("names-before", Writes::AsRouted, 4).await;
    it.c.set_before_complete(None);
    for _ in 0..3 {
        for node in [&it.a, &it.c] {
            let _ = node.report_all().await;
            let _ = node.run_once().await;
        }
    }
    let a_addr = it.a.shard_addr("s0").unwrap();
    let a_log = node_health(&a_addr, it.a.keepalive()).await.unwrap();
    let a_log = a_log.wal_log_id;
    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "c");
    let stood = it.c.placed("s0").unwrap();
    assert_eq!(stood.cursor_log, a_log);
    it.c.lead_once().await.unwrap();
    let c_addr = it.c.shard_addr("s0").unwrap();
    let health = node_health(&c_addr, it.c.keepalive()).await.unwrap();
    let named = health.wal_took_in.iter().find(|log| log.log_id == a_log);
    assert_eq!(named.map(|log| log.end_clock), Some(stood.cursor_clock));
    assert_ne!(health.wal_log_id, a_log);
    // The agent's report carries it to the plane.
    it.c.report_all().await.unwrap();
    let plan = it.plan().await;
    let c = plan.replicas.iter().find(|it| it.node_id == "c").unwrap();
    let at = c.log_position.as_ref().unwrap();
    let named = at.took_in.iter().find(|log| log.log_id == a_log);
    assert_eq!(named.map(|log| log.end_clock), Some(stood.cursor_clock));
    it.ended();
}

/// `c` or `d` leads, `e` and `f` follow. The primary starts again, reports, and
/// takes a row under its new log identity. `e` reads that row before the next
/// report; when `forgets`, its node ran a version before the names until now, so
/// its copy has none, and its cursor is in the new identity while the plane has
/// the old one. The primary is lost before its next report, with `e` and `f`
/// there: `f`, which lacks the row, does not take over.
async fn a_copy_with_the_row_of_a_restarted_primary_is_not_passed_over(forgets: bool) {
    let it = Move::to_come(&format!("unnamed-{forgets}"), Writes::AsRouted, 5).await;
    it.c.set_before_complete(None);
    let dir = directory(&format!("unnamed-def-{forgets}"));
    let [d, e, f] = ["d", "e", "f"].map(|id| {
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
    let early = "an early row".to_string();
    add_rows(
        &lead.shard_addr("s0").unwrap(),
        std::slice::from_ref(&early),
    )
    .await
    .unwrap();
    lead.report_all().await.unwrap();
    e.register().await.unwrap();
    f.register().await.unwrap();
    for _ in 0..6 {
        let reconcile = ReconcileClusterRequest::default();
        it.control().reconcile_cluster(reconcile).await.unwrap();
        for node in [&lead, &f, &e] {
            let _ = node.run_once().await;
            let _ = node.report_all().await;
        }
    }
    let lead = started_again(&it, &lead).await;
    lead.register().await.unwrap();
    lead.report_all().await.unwrap();
    for node in [&f, &e] {
        let _ = node.run_once().await;
        let _ = node.report_all().await;
    }
    let row = "the confirmed one".to_string();
    add_rows(&lead.shard_addr("s0").unwrap(), std::slice::from_ref(&row))
        .await
        .unwrap();
    if forgets {
        e.served("s0").unwrap().node.forget_name();
    }
    e.run_once().await.unwrap();
    e.report_all().await.unwrap();
    assert!(has(&e, &row).await && !has(&f, &row).await);
    lose(&it.record_of_the_plane, &lead, &[&f, &e]).await;
    let now = it.primary().await;
    for node in [&lead, &d, &e, &f] {
        node.stop();
    }
    it.ended();
    // The copy with every row takes over: it has, or takes, the name of the shard.
    assert_eq!(now, "e", "the ready copy on e has the row");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_made_before_the_names_with_the_row_is_not_passed_over() {
    a_copy_with_the_row_of_a_restarted_primary_is_not_passed_over(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_named_copy_with_the_row_of_a_restarted_primary_is_not_passed_over() {
    a_copy_with_the_row_of_a_restarted_primary_is_not_passed_over(false).await;
}
