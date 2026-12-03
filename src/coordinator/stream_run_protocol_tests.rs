//! A shard that keeps talking after its scan certificate fails the
//! request with a status that names it; the collection never panics.

use super::*;

type Payload = stream_search_response::Payload;

fn certificate() -> Payload {
    Payload::Summary(StreamSearchSummary {
        completed: true,
        ..Default::default()
    })
}

fn row_certificate() -> Payload {
    Payload::IdentityReady(crate::pb::StreamIdentityReady {
        scan: Some(StreamSearchSummary {
            completed: true,
            scoring_fingerprint: "fp".into(),
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn parent_batch(id: u64) -> Payload {
    let bytes = id
        .to_le_bytes()
        .into_iter()
        .chain((-1.0_f32).to_le_bytes())
        .chain(id.to_le_bytes())
        .collect();
    Payload::Batch(crate::pb::StreamSearchBatch { hits: bytes })
}

fn row_batch(id: u64) -> Payload {
    let bytes = id
        .to_le_bytes()
        .into_iter()
        .chain((-1.0_f32).to_le_bytes())
        .collect();
    Payload::Batch(crate::pb::StreamSearchBatch { hits: bytes })
}

/// Runs the collection of a two-shard stream whose children send
/// `messages` in order, then finishes it. The reply lane stays open, so
/// the loop ends only when it has counted both shards complete or
/// refused a message.
async fn collect_two_shards(
    collapse: bool,
    messages: Vec<(usize, Payload)>,
) -> Result<StreamRunResult, Status> {
    let coordinator = CoordinatorServiceImpl::new(vec!["unused".into(); 2]);
    let filters = RequestFilters::default();
    let (tx, merged_rx) = mpsc::channel(messages.len());
    for (shard, payload) in messages {
        let message = StreamSearchResponse {
            payload: Some(payload),
        };
        tx.send((shard, Ok(Some(message)))).await.unwrap();
    }
    let query = StreamQuery {
        request_id: "after-certificate",
        vector: &[1.0],
        k: 4,
        initial_floor: None,
        filters: &filters,
        collapse,
    };
    let mut run = StreamRun {
        query,
        fanout: StreamFanout {
            scoped: false,
            readers: tokio::task::JoinSet::new(),
            merged_rx,
            floor_txs: vec![None, None],
            udp_lanes: vec![None, None],
            udp_socket: None,
            udp_key: None,
            udp_seq: Arc::new(std::sync::atomic::AtomicU32::new(0)),
        },
        collector: StreamCollector::new(query.k, collapse),
        completion: StreamCompletion::new(2, None, (None, None), None),
        known: CoordinatorServiceImpl::filter_known(&filters, None),
        identity_limits: query.identity_limits(),
        scoring_fingerprint: None,
    };
    let result = match run.collect(&coordinator).await {
        Ok(()) if collapse => run.finish(&coordinator).await,
        Ok(()) => Ok(StreamRunResult::empty()),
        Err(status) => Err(status),
    };
    drop(tx);
    result
}

fn assert_refused(result: Result<StreamRunResult, Status>, message: &str) {
    let status = result.err().expect("the shard's extra message is refused");
    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(status.message(), message);
}

#[tokio::test]
async fn a_second_collapse_summary_is_refused_before_it_counts_the_shard_twice() {
    // Shard 1 never answers: counting shard 0 twice would end the
    // collection with shard 1's summary missing.
    let result = collect_two_shards(true, vec![(0, certificate()), (0, certificate())]).await;
    assert_refused(result, "shard 0 sent a second scan certificate");
}

#[tokio::test]
async fn a_collapse_batch_after_its_summary_is_refused() {
    let result = collect_two_shards(
        true,
        vec![(1, certificate()), (1, parent_batch(5)), (0, certificate())],
    )
    .await;
    assert_refused(
        result,
        "shard 1 sent a candidate batch after its scan certificate",
    );
}

#[tokio::test]
async fn a_well_behaved_collapse_stream_still_finishes() {
    let result = collect_two_shards(
        true,
        vec![
            (0, parent_batch(5)),
            (1, parent_batch(6)),
            (0, certificate()),
            (1, certificate()),
        ],
    )
    .await
    .expect("each shard certified once");
    assert_eq!(result.summaries.len(), 2);
    assert_eq!(result.hits.len(), 2);
}

#[tokio::test]
async fn a_row_shard_is_refused_after_its_identity_certificate() {
    let second = collect_two_shards(false, vec![(0, row_certificate()), (0, row_certificate())]);
    assert_refused(second.await, "shard 0 sent a second scan certificate");
    let batch = collect_two_shards(false, vec![(1, row_certificate()), (1, row_batch(5))]);
    assert_refused(
        batch.await,
        "shard 1 sent a candidate batch after its scan certificate",
    );
}
