//! A failed-over shard's rows come from one copy only. Row ids are
//! physical locators that each copy numbers on its own (compaction
//! renumbers them), so here the replica numbers the primary's documents
//! differently, as a compacted copy would.

use super::*;

/// Shard 1 fails over as `StreamRun::fail_over` does, without opening a
/// real replica: the replica's deliveries are the test's.
fn fail_over_shard_1(run: &mut StreamRun<'_>) {
    run.fanout.answer_with_replica(1);
    run.set_primary_aside(1, &Status::unavailable("primary went away"));
}

const PRIMARY_OF_0: CopyTag = CopyTag::primary(0);
const PRIMARY_OF_1: CopyTag = CopyTag::primary(1);
const REPLICA_OF_1: CopyTag = CopyTag::replica(1);

fn query(filters: &RequestFilters) -> StreamQuery<'_> {
    StreamQuery {
        request_id: "failover",
        vector: &[1.0],
        k: 3,
        initial_floor: None,
        filters,
        collapse: false,
    }
}

/// Shard 1's primary sends two documents and fails; shard 0 sends one.
async fn primary_sent_two_rows(
    run: &mut StreamRun<'_>,
    shards: &Shards,
    coordinator: &CoordinatorServiceImpl,
) {
    for (tag, row) in [
        (PRIMARY_OF_1, one_row(7, 0.90, b"doc-a")),
        (PRIMARY_OF_1, one_row(8, 0.80, b"doc-b")),
        (PRIMARY_OF_0, one_row(1, 0.85, b"doc-0")),
    ] {
        shards.replies.send((tag, Ok(Some(row)))).await.unwrap();
        let delivery = run.fanout.next_delivery().await.unwrap();
        run.inbound(coordinator, delivery).unwrap();
    }
    fail_over_shard_1(run);
}

fn ids(result: &StreamRunResult) -> Vec<(u64, Vec<u8>)> {
    result
        .hits
        .iter()
        .map(|hit| (hit.vector_id, hit.identity.clone().unwrap().document_key))
        .collect()
}

#[tokio::test]
async fn a_replica_that_numbers_rows_otherwise_answers_for_the_whole_shard() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters));
    primary_sent_two_rows(&mut run, &shards, &coordinator).await;
    for (tag, reply) in [
        // A row the primary had queued before it failed no longer counts.
        (PRIMARY_OF_1, Ok(Some(one_row(9, 0.99, b"doc-late")))),
        (REPLICA_OF_1, Ok(Some(one_row(70, 0.90, b"doc-a")))),
        (REPLICA_OF_1, Ok(Some(one_row(80, 0.80, b"doc-b")))),
        (REPLICA_OF_1, Ok(Some(certified_scan(2)))),
        (PRIMARY_OF_0, Ok(Some(certified_scan(1)))),
    ] {
        shards.replies.send((tag, reply)).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(
        ids(&result),
        vec![
            (70, b"doc-a".to_vec()),
            (1, b"doc-0".to_vec()),
            (80, b"doc-b".to_vec()),
        ],
        "each document once, under the replica's ids"
    );
}

#[tokio::test]
async fn a_replica_that_fails_before_sending_anything_leaves_the_primarys_rows() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters));
    primary_sent_two_rows(&mut run, &shards, &coordinator).await;
    for (tag, reply) in [
        (REPLICA_OF_1, Err(Status::unavailable("replica went away"))),
        (PRIMARY_OF_0, Ok(Some(certified_scan(1)))),
    ] {
        shards.replies.send((tag, reply)).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(
        ids(&result),
        vec![
            (7, b"doc-a".to_vec()),
            (1, b"doc-0".to_vec()),
            (8, b"doc-b".to_vec()),
        ],
        "the primary's rows, which pruned the other shards, stay"
    );
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Warn);
    assert_eq!(outcome.coverage.shards_partial, 1);
    assert_eq!(
        reasons(&coordinator),
        vec![(QueryIssueReason::ShardUnavailable as i32, Some(1))],
        "the answer kept the rows that raised the floor"
    );
}

/// Shard 1's replica sends one row and fails; shard 0 finishes.
async fn replica_fails_after_one_row(
    coordinator: &CoordinatorServiceImpl,
) -> Result<StreamRunResult, Status> {
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters));
    primary_sent_two_rows(&mut run, &shards, coordinator).await;
    assert_eq!(
        run.completion.floors_sent, 1,
        "the primary's rows raised a floor"
    );
    for (tag, reply) in [
        (REPLICA_OF_1, Ok(Some(one_row(70, 0.90, b"doc-a")))),
        (REPLICA_OF_1, Err(Status::unavailable("replica went away"))),
        (PRIMARY_OF_0, Ok(Some(certified_scan(1)))),
    ] {
        shards.replies.send((tag, reply)).await.unwrap();
    }
    run.collect(coordinator).await?;
    run.finish(coordinator).await
}

fn reasons(coordinator: &CoordinatorServiceImpl) -> Vec<(i32, Option<u32>)> {
    let outcome = coordinator.request_outcome().unwrap();
    outcome
        .issues
        .iter()
        .map(|issue| (issue.reason, issue.shard))
        .collect()
}

#[tokio::test]
async fn a_replica_that_fails_after_sending_keeps_only_its_own_rows_and_says_it_may_be_short() {
    let coordinator = scoped(true);
    let result = replica_fails_after_one_row(&coordinator).await.unwrap();
    assert_eq!(
        ids(&result),
        vec![(70, b"doc-a".to_vec()), (1, b"doc-0".to_vec())],
        "no row of the primary beside the replica's, and fewer than k"
    );
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Warn);
    assert_eq!(outcome.coverage.shards_partial, 1);
    assert_eq!(
        reasons(&coordinator),
        vec![
            (QueryIssueReason::ShardUnavailable as i32, Some(1)),
            (QueryIssueReason::PrunedByDroppedRows as i32, Some(1)),
        ]
    );
}

#[tokio::test]
async fn dropped_rows_that_raised_no_floor_leave_no_short_answer_warning() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    // Room for five rows: the three sent fill no page, so no floor is shared.
    let (mut run, shards) = two_shard_run(StreamQuery {
        k: 5,
        ..query(&filters)
    });
    primary_sent_two_rows(&mut run, &shards, &coordinator).await;
    assert_eq!(run.completion.floors_sent, 0, "no floor was shared");
    for (tag, reply) in [
        (REPLICA_OF_1, Ok(Some(one_row(70, 0.90, b"doc-a")))),
        (REPLICA_OF_1, Err(Status::unavailable("replica went away"))),
        (PRIMARY_OF_0, Ok(Some(certified_scan(1)))),
    ] {
        shards.replies.send((tag, reply)).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(
        ids(&result),
        vec![(70, b"doc-a".to_vec()), (1, b"doc-0".to_vec())],
        "only the replica's rows, as when a floor was shared"
    );
    assert_eq!(
        reasons(&coordinator),
        vec![(QueryIssueReason::ShardUnavailable as i32, Some(1))],
        "no floor pruned another shard: the loss alone says what is missing"
    );
}

#[tokio::test]
async fn a_request_that_refuses_a_partial_answer_fails_when_the_replica_fails_after_sending() {
    let coordinator = scoped(false);
    let error = replica_fails_after_one_row(&coordinator)
        .await
        .err()
        .expect("a strict request has no partial answer");
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(error.message().starts_with("shard 1 failed: "), "{error}");
}

#[test]
fn a_parent_collector_gives_back_one_shards_chunks() {
    let mut parents = crate::coordinator::stream_collapse::ParentCollector::new(2);
    let record = |doc: u64, score: f32, parent: u64| {
        let mut bytes = doc.to_le_bytes().to_vec();
        bytes.extend(score.to_le_bytes());
        bytes.extend(parent.to_le_bytes());
        bytes
    };
    parents.batch(0, &record(1, 0.9, 100), 2).unwrap();
    parents
        .batch(1, &[record(7, 0.95, 100), record(8, 0.5, 200)].concat(), 2)
        .unwrap();
    let mut taken = parents.take_shard(1);
    taken.sort_by_key(|chunk| chunk.1);
    assert_eq!(taken, vec![(1, 7, 0.95, 100), (1, 8, 0.5, 200)]);
    // The replica's ids for the same chunks are new to the collector.
    parents.batch(1, &record(70, 0.95, 100), 2).unwrap();
    let (hits, groups, _, seen) = parents.finish(2);
    assert_eq!(hits.len(), 1);
    assert_eq!((hits[0].vector_id, hits[0].parent_id), (70, 100));
    let chunks: Vec<u64> = groups[0]
        .chunks
        .iter()
        .map(|chunk| chunk.vector_id)
        .collect();
    assert_eq!(chunks, vec![70, 1]);
    assert!(!seen.contains(&(1, 7)) && seen.contains(&(1, 70)));
}
