//! A shard that keeps talking after its scan certificate fails the
//! request with an Internal status that names it, on a collapse stream
//! and on a row stream with an identity exchange to follow. The clock is
//! paused, so a collection that waits for more ends at the shard timeout
//! instead of hanging.

use super::*;

type Payload = stream_search_response::Payload;

fn reply(payload: Payload) -> StreamSearchResponse {
    StreamSearchResponse {
        payload: Some(payload),
    }
}

/// One collapse row: chunk `id` of parent `id`.
fn parent_row(id: u64) -> StreamSearchResponse {
    let mut hits = id.to_le_bytes().to_vec();
    hits.extend(0.5f32.to_le_bytes());
    hits.extend(id.to_le_bytes());
    reply(Payload::Batch(StreamSearchBatch {
        hits,
        identities: vec![Default::default()],
        ..Default::default()
    }))
}

/// The certificate that opens a row stream's identity exchange.
fn identity_ready() -> StreamSearchResponse {
    let Some(Payload::Summary(scan)) = certified_scan(0).payload else {
        unreachable!("a certified scan is a summary")
    };
    reply(Payload::IdentityReady(crate::pb::StreamIdentityReady {
        scan: Some(scan),
        range: None,
    }))
}

/// Runs the collection of a two-shard stream whose shards send `messages`
/// in order, then finishes it.
async fn collect(
    collapse: bool,
    messages: Vec<(usize, StreamSearchResponse)>,
) -> Result<StreamRunResult, Status> {
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "after-certificate",
        vector: &[1.0],
        k: 4,
        initial_floor: None,
        filters: &filters,
        collect: Collect::parents_if(collapse),
    };
    let (mut run, shards) = two_shard_run(query);
    if !collapse {
        run.identity_limits = Some(crate::pb::StreamIdentityLimits {
            max_rows: 4,
            max_response_bytes: 1024,
            timeout_ms: 1_000,
        });
    }
    for (shard, message) in messages {
        shards
            .replies
            .send((CopyTag::first(shard), Ok(Some(message))))
            .await
            .unwrap();
    }
    run.collect(&coordinator).await?;
    if !collapse {
        return Ok(StreamRunResult::empty());
    }
    run.finish(&coordinator).await
}

fn assert_refused(result: Result<StreamRunResult, Status>, message: &str) {
    let status = result.err().expect("the shard's extra message is refused");
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert_eq!(status.message(), message);
}

#[tokio::test(start_paused = true)]
async fn a_second_collapse_summary_is_refused_before_it_counts_the_shard_twice() {
    // Shard 1 never answers: counting shard 0 twice would end the
    // collection with shard 1's summary missing.
    let twice = vec![(0, certified_scan(0)), (0, certified_scan(0))];
    assert_refused(
        collect(true, twice).await,
        "shard 0 certified its scan twice",
    );
}

#[tokio::test(start_paused = true)]
async fn collapse_rows_after_a_summary_are_refused() {
    let late = vec![(1, certified_scan(0)), (1, parent_row(5))];
    assert_refused(
        collect(true, late).await,
        "shard 1 sent rows after certifying its scan",
    );
}

#[tokio::test(start_paused = true)]
async fn an_empty_collapse_message_after_a_summary_is_refused() {
    let empty = StreamSearchResponse { payload: None };
    let late = vec![(0, certified_scan(0)), (0, empty)];
    assert_refused(
        collect(true, late).await,
        "shard 0 sent a message after certifying its scan",
    );
}

#[tokio::test(start_paused = true)]
async fn a_well_behaved_collapse_stream_still_finishes() {
    let messages = vec![
        (0, parent_row(5)),
        (1, parent_row(6)),
        (0, certified_scan(1)),
        (1, certified_scan(1)),
    ];
    let result = collect(true, messages)
        .await
        .expect("each shard certified once");
    assert!(result.summaries.iter().all(StreamSearchSummary::certified));
    let mut ids: Vec<u64> = result.hits.iter().map(|hit| hit.vector_id).collect();
    ids.sort_unstable();
    assert_eq!(ids, [5, 6]);
}

#[tokio::test(start_paused = true)]
async fn a_row_shard_is_refused_after_it_opens_its_identity_exchange() {
    let cases = [
        (identity_ready(), "shard 0 certified its scan twice"),
        (certified_scan(0), "shard 0 certified its scan twice"),
        (
            one_row(5, 0.5, b"doc-5"),
            "shard 0 sent rows after certifying its scan",
        ),
    ];
    for (after, refusal) in cases {
        let messages = vec![(0, identity_ready()), (0, after)];
        assert_refused(collect(false, messages).await, refusal);
    }
}
