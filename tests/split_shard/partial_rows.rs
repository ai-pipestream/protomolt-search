//! `SPLIT_SHARD` of a shard with rows without a document and rows without a
//! vector.

use super::sub_range::{fleet_of, key_hash, open_shard, primaries};
use super::*;

/// The first child gets a row of each kind in its baseline, so it holds more
/// rows than vectors and more than documents. The second one gets a whole
/// row there, and a document through the live tail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_with_both_kinds_of_partial_rows_splits() {
    let dir = tempdir("split-partial-rows");
    let low = |i: &usize| key_hash(*i) <= u64::MAX / 2;
    let first: Vec<usize> = (0..).filter(low).take(3).collect();
    let second: Vec<usize> = (0..).filter(|i| !low(i)).take(2).collect();
    let (node, addr) = open_shard(dir.join("a/s0/shard"), 0).await;
    add_vector_keyed(&addr, first[0]).await.unwrap();
    ingest_keyed(&addr, first[1]).await.unwrap();
    ingest_keyed(&addr, second[0]).await.unwrap();
    client(&addr).await.flush(FlushRequest {}).await.unwrap();
    add_document_keyed(&addr, first[2]).await.unwrap();
    client(&addr).await.flush(FlushRequest {}).await.unwrap();

    let fleet = fleet_of(&dir, vec![(node, addr)], &[(0, u64::MAX)], 3).await;
    fleet.agent.register().await.unwrap();
    assert_eq!(fleet.agent.report_all().await.unwrap(), 1);
    let plan = reconcile(&fleet.control_addr).await;
    let split = PlacementActionKind::SplitShard as i32;
    assert!(plan.actions.iter().any(|action| action.kind == split));
    add_document_keyed(&fleet.addrs[0], second[1])
        .await
        .unwrap();
    fleet.agent.run_once().await.unwrap();

    let children = primaries(&reconcile(&fleet.control_addr).await, "s0-");
    let rows: Vec<u64> = children.iter().map(|child| child.rows).collect();
    assert_eq!(rows, [3, 2]);
    for (child, documents) in children.iter().zip([2, 2]) {
        let mut child = client(&child.addr).await;
        let health = child.health(HealthRequest {}).await.unwrap().into_inner();
        assert_eq!(health.bm25_docs, documents);
    }
}
