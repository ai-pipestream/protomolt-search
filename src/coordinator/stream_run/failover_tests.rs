//! A failed-over shard's rows come from one copy only. Row ids are
//! physical locators that each copy numbers on its own (compaction
//! renumbers them), so here the replica numbers the primary's documents
//! differently, as a compacted copy would.

use super::*;

/// Shard 1 fails over as `StreamRun::fail_over` does, without opening a
/// real replica: the replica's deliveries are the test's.
fn fail_over_shard_1(run: &mut StreamRun<'_>) {
    run.fanout.answer_with_replica(1);
    run.set_rows_aside(1, &Status::unavailable("primary went away"));
}

const PRIMARY_OF_0: CopyTag = CopyTag::first(0);
const PRIMARY_OF_1: CopyTag = CopyTag::first(1);
const REPLICA_OF_1: CopyTag = CopyTag::replica(1);

fn query(filters: &RequestFilters) -> StreamQuery<'_> {
    StreamQuery {
        request_id: "failover",
        vector: &[1.0],
        k: 3,
        initial_floor: None,
        filters,
        collect: Collect::Rows,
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
    let mut parents = crate::coordinator::stream_collapse::ParentCollector::new(2, false);
    let batch = |rows: &[(u64, f32, u64)]| {
        let mut hits = Vec::new();
        for (doc, score, parent) in rows {
            hits.extend(doc.to_le_bytes());
            hits.extend(score.to_le_bytes());
            hits.extend(parent.to_le_bytes());
        }
        StreamSearchBatch {
            hits,
            identities: Vec::new(),
            ..Default::default()
        }
    };
    parents.batch(0, batch(&[(1, 0.9, 100)]), 2).unwrap();
    let rows = [(7, 0.95, 100), (8, 0.5, 200)];
    parents.batch(1, batch(&rows), 2).unwrap();
    let mut taken = parents.take_shard(1);
    taken.sort_by_key(|chunk| chunk.id);
    let taken: Vec<_> = taken
        .iter()
        .map(|chunk| (chunk.shard, chunk.id, chunk.score, chunk.parent))
        .collect();
    assert_eq!(taken, vec![(1, 7, 0.95, 100), (1, 8, 0.5, 200)]);
    // The replica's ids for the same chunks are new to the collector.
    parents.batch(1, batch(&[(70, 0.95, 100)]), 2).unwrap();
    let groups = parents.finish(2).groups;
    assert_eq!(groups.len(), 1);
    let chunks: Vec<_> = groups[0]
        .iter()
        .map(|chunk| (chunk.shard, chunk.id))
        .collect();
    assert_eq!(chunks, vec![(1, 70), (0, 1)]);
}

/// Shard 0's row at 0.50 was on its way when the floor (just under 0.80)
/// was shared; shard 0 then leaves out its row at 0.70, which that floor
/// pruned. The replica's walk misses doc-b. The answer holds k rows, but
/// the last one scores below the shared floor, so a better one is missing.
#[tokio::test]
async fn a_full_answer_with_a_row_below_the_shared_floor_is_told() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters));
    primary_sent_two_rows(&mut run, &shards, &coordinator).await;
    assert_eq!(run.completion.floors_sent, 1);
    for (tag, reply) in [
        (PRIMARY_OF_0, one_row(2, 0.50, b"doc-on-its-way")),
        (REPLICA_OF_1, one_row(70, 0.90, b"doc-a")),
        (REPLICA_OF_1, certified_scan(1)),
        (PRIMARY_OF_0, certified_scan(2)),
    ] {
        shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(result.hits.len(), 3);
    assert_eq!(
        reasons(&coordinator),
        vec![
            (QueryIssueReason::ReplicaFailover as i32, Some(1)),
            (QueryIssueReason::PrunedByDroppedRows as i32, Some(1)),
        ]
    );
}

/// The same answer, given to a request that takes no partial one, is an
/// error that names the shard and what its primary broke with.
#[tokio::test]
async fn an_answer_left_short_by_dropped_rows_is_refused_when_none_partial_is_taken() {
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters));
    primary_sent_two_rows(&mut run, &shards, &coordinator).await;
    for (tag, reply) in [
        (PRIMARY_OF_0, one_row(2, 0.50, b"doc-on-its-way")),
        (REPLICA_OF_1, one_row(70, 0.90, b"doc-a")),
        (REPLICA_OF_1, certified_scan(1)),
        (PRIMARY_OF_0, certified_scan(2)),
    ] {
        shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    assert_eq!(run.short_by_dropped_rows(), Some(1));
    let refused = run.finish(&coordinator).await.err().unwrap();
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    assert!(refused.message().contains("shard 1 failed"), "{refused}");
}

/// The floor came from shard 0's own rows: shard 1's primary had sent
/// nothing, so nothing was dropped and the loss alone is told.
#[tokio::test]
async fn a_primary_that_sent_nothing_leaves_no_dropped_rows_to_tell_of() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(query(&filters));
    for (row, score) in [(1, 0.9), (2, 0.8), (3, 0.7)] {
        let batch = one_row(row, score, format!("doc-{row}").as_bytes());
        shards
            .replies
            .send((PRIMARY_OF_0, Ok(Some(batch))))
            .await
            .unwrap();
        let inbound = run.fanout.next_delivery().await.unwrap();
        run.inbound(&coordinator, inbound).unwrap();
    }
    assert_eq!(run.completion.floors_sent, 1);
    fail_over_shard_1(&mut run);
    for (tag, reply) in [
        (REPLICA_OF_1, Ok(Some(one_row(70, 0.95, b"doc-a")))),
        (REPLICA_OF_1, Err(Status::unavailable("replica went away"))),
        (PRIMARY_OF_0, Ok(Some(certified_scan(3)))),
    ] {
        shards.replies.send((tag, reply)).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    run.finish(&coordinator).await.unwrap();
    assert_eq!(
        reasons(&coordinator),
        vec![(QueryIssueReason::ShardUnavailable as i32, Some(1))]
    );
}

/// A scan under a principal's grants reads the copies its barrier
/// admitted, so it holds no replica ready.
#[tokio::test]
async fn a_scoped_scan_holds_no_replica_ready() {
    let claim = crate::stats_identity::StatsClaim::required(4, &[1; 32]).unwrap();
    let filters = RequestFilters::default();
    for scoped_scan in [false, true] {
        let mut coordinator = CoordinatorServiceImpl::new(vec![SHARD_A.into(), SHARD_B.into()])
            .with_vector_field("vector", crate::harness::TEST_MODEL)
            .with_replicas(vec![None, Some("http://shard-b-replica".into())]);
        if scoped_scan {
            coordinator.document_visibility = Some(crate::pb::DocumentVisibility {
                filter: crate::cel::compile_filter("audience == 'public'").unwrap(),
            });
            coordinator.query_read_versions = Some(Arc::new(vec![claim, claim]));
        }
        let query = query(&filters);
        let open = query.open_context(1_000).unwrap();
        let fanout = coordinator.open_stream_context(open, None).unwrap();
        let ready: Vec<bool> = fanout.failovers.iter().map(Option::is_some).collect();
        assert_eq!(ready, vec![false, !scoped_scan]);
    }
}

fn many_rows(rows: impl IntoIterator<Item = (u64, f32)>) -> StreamSearchResponse {
    let mut batch = StreamSearchBatch::default();
    for (id, score) in rows {
        batch.hits.extend(id.to_le_bytes());
        batch.hits.extend(score.to_le_bytes());
        batch.identities.push(identity(&id.to_le_bytes()));
    }
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Batch(batch)),
    }
}

/// Shard 1's last rows push shard 0's worst three out of the best k just
/// before its primary fails, too few of them for a new floor, and its replica
/// finds one row fewer, as a graph walk may. The places go to the best rows
/// that were found, not to a worse one shard 0 sends later.
#[tokio::test]
async fn rows_pushed_out_just_before_a_failover_come_back() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let (mut run, shards) = two_shard_run(StreamQuery {
        k: 200,
        ..query(&filters)
    });
    let low = |row: u64| 0.1 + row as f32 / 1000.0;
    for (tag, reply) in [
        (PRIMARY_OF_0, many_rows((0..100).map(|row| (row, low(row))))),
        (PRIMARY_OF_1, many_rows((1000..1100).map(|row| (row, 0.5)))),
        (PRIMARY_OF_1, many_rows((1100..1103).map(|row| (row, 0.9)))),
    ] {
        shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
        let inbound = run.fanout.next_delivery().await.unwrap();
        run.inbound(&coordinator, inbound).unwrap();
    }
    fail_over_shard_1(&mut run);
    for (tag, reply) in [
        (REPLICA_OF_1, many_rows((2000..2102).map(|row| (row, 0.5)))),
        (REPLICA_OF_1, certified_scan(102)),
        (PRIMARY_OF_0, many_rows([(500, 0.1005)])),
        (PRIMARY_OF_0, certified_scan(101)),
    ] {
        shards.replies.send((tag, Ok(Some(reply)))).await.unwrap();
    }
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    let held = |row: u64| result.hits.iter().any(|hit| hit.vector_id == row);
    assert_eq!(result.hits.len(), 200);
    assert!(held(2) && !held(500), "row 2 scores higher than row 500");
    assert_eq!(
        reasons(&coordinator),
        vec![(QueryIssueReason::ReplicaFailover as i32, Some(1))]
    );
}

fn floors_told(requests: &mut mpsc::Receiver<StreamSearchRequest>) -> Vec<f32> {
    std::iter::from_fn(|| requests.try_recv().ok())
        .filter_map(|request| match request.payload {
            Some(stream_search_request::Payload::FloorUpdate(update)) => Some(update.floor),
            _ => None,
        })
        .collect()
}

/// Batches that wait together raise the floor once, to where the last of
/// them puts it, and never for more of them than there are shards.
#[tokio::test]
async fn batches_that_wait_together_share_one_floor() {
    for (waiting, want) in [(1, vec![0.51]), (2, vec![0.52]), (3, vec![0.52, 0.53])] {
        let coordinator = scoped(true);
        let filters = RequestFilters::default();
        let mut asked = query(&filters);
        asked.k = 1;
        let (mut run, mut shards) = two_shard_run(asked);
        for (row, score) in (0..waiting).zip([0.51, 0.52, 0.53]) {
            let reply = Ok(Some(one_row(row, score, b"doc")));
            shards.replies.send((PRIMARY_OF_0, reply)).await.unwrap();
        }
        for _ in 0..waiting {
            let inbound = run.fanout.next_delivery().await.unwrap();
            run.inbound(&coordinator, inbound).unwrap();
        }
        let want: Vec<f32> = want.into_iter().map(f32::next_down).collect();
        for requests in &mut shards.requests {
            assert_eq!(floors_told(requests), want, "{waiting} batches");
        }
        assert_eq!(run.completion.floors_sent, want.len() as u64);
        assert_eq!(Some(&run.completion.last_floor), want.last());
    }
}

/// A floor held back while batches waited goes out before a shard's failure
/// is weighed: the rows set aside then count as having pruned the others.
#[tokio::test]
async fn a_held_floor_goes_out_before_a_shard_fails() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let mut asked = query(&filters);
    asked.k = 1;
    let (mut run, mut shards) = two_shard_run(asked);
    for (tag, reply) in [
        (PRIMARY_OF_1, Ok(Some(one_row(7, 0.90, b"doc-a")))),
        (PRIMARY_OF_0, Ok(Some(certified_scan(0)))),
    ] {
        shards.replies.send((tag, reply)).await.unwrap();
    }
    let inbound = run.fanout.next_delivery().await.unwrap();
    run.inbound(&coordinator, inbound).unwrap();
    assert!(floors_told(&mut shards.requests[1]).is_empty(), "held back");
    let inbound = run.fanout.next_delivery().await.unwrap();
    run.inbound(&coordinator, inbound).unwrap();
    assert_eq!(
        floors_told(&mut shards.requests[1]),
        vec![0.90_f32.next_down()]
    );
    fail_over_shard_1(&mut run);
    assert!(run.completion.pruned_with[1]);
}
