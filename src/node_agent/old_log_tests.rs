//! The old primary's log after a client's row at the new primary. Before a copy
//! had turns, the catch-up round that it had begun read that log on, found the
//! row's number taken, and removed the client's row (a reviewer's probe on main
//! b62efba9).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tonic::transport::Channel;

use super::closed_tests::over;
use super::lifecycle_tests::channel_to;
use super::split::retry_tests::{agent_with, directory, filled, keyed, Server, DIM, ROWS};
use super::{NodeAgent, ServedShard};
use crate::analyzer::body_spec;
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::harness::unit_vectors;
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    AddDocumentsRequest, AddVectorsRequest, DeleteDocumentsRequest, GetClusterPlanRequest,
    GetDocumentsRequest, ReconcileClusterRequest, RenewNodeLeaseRequest, ShardReplicaRole,
};

async fn add_row(addr: &str, key: &str) -> Result<(), tonic::Status> {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let keys = [key.as_bytes().to_vec()];
    let document = AddDocumentsRequest {
        text: format!("document {key}"),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    client.add_documents(keyed(vec![document], &keys)).await?;
    let vector = AddVectorsRequest {
        vectors: unit_vectors(1, DIM, 99),
        dim: DIM as u32,
        embedding_model: crate::harness::TEST_MODEL.into(),
        ..Default::default()
    };
    client.add_vectors(keyed(vec![vector], &keys)).await?;
    Ok(())
}

/// The nodes and the plane of the test.
struct Nodes {
    a: NodeAgent,
    a_addr: String,
    c: NodeAgent,
    plane: Channel,
    clock: DurableControlPlane,
}

/// `a` has the shard, and `c` is to have a copy of it.
async fn a_and_c(dir: &std::path::Path) -> (Nodes, Server) {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        split_rows: u64::MAX,
        compact_segments: u32::MAX,
        merge_rows: 0,
        ..Default::default()
    })
    .with_a_still_clock();
    let clock = plane.clone();
    let plane = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
    let (node, a_addr, server) = filled(dir.join("source")).await;
    let source = ServedShard::configured("s0", node, a_addr.clone(), Some((0, u64::MAX)));
    let a = agent_with(&dir.join("a"), "a", "http://plane", vec![source]);
    *a.inner.control.lock().unwrap() = Some(ClusterControlClient::new(plane.clone()));
    let c = agent_with(&dir.join("c"), "c", "http://plane", Vec::new());
    let c = over(plane.clone(), c.inner.config.clone());
    a.register().await.unwrap();
    c.register().await.unwrap();
    a.report_all().await.unwrap();
    let nodes = Nodes {
        a,
        a_addr,
        c,
        plane,
        clock,
    };
    (nodes, server)
}

/// In the middle of `c`'s round: `a` has a row and its removal, the plane loses
/// `a` and makes `c` the primary, and a client writes to `c` by the new route.
async fn late_rows(nodes: &Nodes) {
    add_row(&nodes.a_addr, "only in a").await.unwrap();
    let mut client = NodeServiceClient::connect(nodes.a_addr.clone())
        .await
        .unwrap();
    let gone = DeleteDocumentsRequest {
        doc_ids: vec![ROWS],
        ..Default::default()
    };
    client.delete_documents(gone).await.unwrap();
    let mut control = ClusterControlClient::new(nodes.plane.clone());
    let last = RenewNodeLeaseRequest {
        node_id: "a".into(),
        lease_token: nodes.a.lease().unwrap().lease_token,
        lease_ms: 1_000,
        ..Default::default()
    };
    let lease = control.renew_node_lease(last).await.unwrap().into_inner();
    nodes.clock.let_pass(lease.lease_ms);
    control
        .reconcile_cluster(ReconcileClusterRequest::default())
        .await
        .unwrap();
    let plan = control.get_cluster_plan(GetClusterPlanRequest::default());
    let plan = plan.await.unwrap().into_inner();
    let primary = plan
        .replicas
        .iter()
        .find(|it| it.role() == ShardReplicaRole::Primary);
    assert_eq!(primary.unwrap().node_id, "c");
    let c_addr = nodes.c.shard_addr("s0").unwrap();
    assert_eq!(plan.topology[0].addr, c_addr);
    nodes.c.lead_once().await.unwrap();
    add_row(&c_addr, "to the new primary").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_old_log_does_not_take_a_row_of_the_new_primary() {
    let dir = directory("old-log-new-row");
    let (nodes, _server) = a_and_c(&dir).await;
    let nodes = Arc::new(nodes);
    let (hooked, wrote) = (Arc::downgrade(&nodes), Arc::new(AtomicBool::new(false)));
    let once = wrote.clone();
    nodes.c.set_before_complete(Some(Arc::new(move || {
        let (nodes, once) = (hooked.upgrade().unwrap(), once.clone());
        Box::pin(async move {
            if !once.swap(true, Ordering::SeqCst) {
                late_rows(&nodes).await;
            }
        })
    })));
    let _ = nodes.c.run_once().await;
    assert!(wrote.load(Ordering::SeqCst));
    let _ = nodes.c.run_once().await;
    let addr = nodes.c.shard_addr("s0").unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let request = GetDocumentsRequest {
        doc_ids: (ROWS..ROWS + 4).collect(),
        ..Default::default()
    };
    let held = client.get_documents(request).await.unwrap().into_inner();
    let texts: Vec<String> = held.documents.into_iter().map(|it| it.text).collect();
    assert_eq!(
        texts,
        ["document to the new primary"],
        "a confirmed row is gone"
    );
    nodes.c.set_before_complete(None);
    nodes.a.stop();
    nodes.c.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
