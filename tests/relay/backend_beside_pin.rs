//! The backend read a root makes while it pins its versions stands for the
//! query over relays as it does over nodes: a relay names the version of its
//! backend answer as it names the version of its statistics.

use super::child_loss::{faulty_leaf, leaves_counted};
use super::*;
use pipestream_search::pb::QueryStatus;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dense_query_over_relays_reads_each_backend_as_often_as_over_nodes() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let inner = relay_over(&[&l[2], &child]).await;
    let outer = relay_over(&[&l[1], &inner]).await;
    let vector = unit_vectors(1, DIM, 0x0C0D_E007);
    let exhaustive = DenseExecutionMode::Exhaustive as i32;
    let dense = QueryRequest {
        k: K,
        selection: Some(common::dense_selection("vec", vector, exhaustive, 0)),
        ..Default::default()
    };
    let mut answers = Vec::new();
    for shards in [
        vec![l[0].clone(), l[1].clone(), l[2].clone(), child.clone()],
        vec![l[0].clone(), outer],
    ] {
        let root = CoordinatorServiceImpl::new(shards);
        // A relay's first scan asks its children for their row counts too.
        run_request(&root, dense.clone()).await.unwrap();
        let before = faults.calls("GetVectorBackend");
        let answer = run_request(&root, dense.clone()).await.unwrap();
        assert_eq!(answer.status, QueryStatus::Success as i32);
        assert_eq!(answer.coverage, leaves_counted(4, 0));
        answers.push((faults.calls("GetVectorBackend") - before, answer.hits));
    }
    let (over_nodes, over_relays) = (&answers[0], &answers[1]);
    assert_eq!(over_nodes.0, 2, "once for the plan, once for the fleet");
    assert_eq!(over_relays, over_nodes);
}
