//! A shard that times out after its rows pruned another shard, or while it
//! still sends rows. The clock is paused: the only thing that ends a query
//! here is the test advancing it.

use tokio::sync::oneshot;

use super::*;
use crate::coordinator::request_policy::RequestAsks;
use crate::coordinator::stream_transport::{CopyDelivery, CopyTag};
use crate::pb::{
    DocumentIdentity, QueryCoverage, QueryIssue, QueryIssueReason, QueryStage, StreamSearchBatch,
};

#[path = "certificate_tests.rs"]
mod certificate_tests;
#[path = "failover_exchange_tests.rs"]
mod failover_exchange_tests;
#[path = "failover_seed_tests.rs"]
mod failover_seed_tests;
#[path = "failover_tests.rs"]
mod failover_tests;
#[path = "late_delivery_tests.rs"]
mod late_delivery_tests;
#[path = "race_exchange_tests.rs"]
mod race_exchange_tests;
#[path = "result_memory_tests.rs"]
mod result_memory_tests;
#[path = "stale_copy_tests.rs"]
mod stale_copy_tests;
#[path = "tagged_row_tests.rs"]
mod tagged_row_tests;
#[path = "widen_tests.rs"]
mod widen_tests;

const SHARD_A: &str = "http://shard-a";
const SHARD_B: &str = "http://shard-b";
const SHARD_TIMEOUT: Duration = Duration::from_millis(5_000);

type ShardReplies = mpsc::Sender<CopyDelivery>;

/// The far ends of a two-shard fan-out: where shards reply, and what the
/// coordinator sent each of them.
struct Shards {
    replies: ShardReplies,
    requests: Vec<mpsc::Receiver<StreamSearchRequest>>,
}

fn two_shard_run(query: StreamQuery<'_>) -> (StreamRun<'_>, Shards) {
    two_shard_run_over(query, 8)
}

/// [`two_shard_run`] with room for `lane` replies the coordinator has not
/// read yet.
fn two_shard_run_over(query: StreamQuery<'_>, lane: usize) -> (StreamRun<'_>, Shards) {
    let (replies, merged_rx) = mpsc::channel(lane);
    let (floor_txs, requests): (Vec<_>, Vec<_>) = (0..2)
        .map(|_| {
            let (tx, rx) = mpsc::channel(8);
            (Some(tx), rx)
        })
        .unzip();
    let fanout = StreamFanout {
        admission: None,
        receipt_by: tokio::time::Instant::now(),
        readers: tokio::task::JoinSet::new(),
        reader_aborts: vec![None, None],
        merged_rx,
        floor_txs,
        udp_lanes: vec![None, None],
        udp_socket: None,
        udp_key: None,
        udp_seq: Arc::new(std::sync::atomic::AtomicU32::new(0)),
        scope: None,
        addresses: vec![SHARD_A.into(), SHARD_B.into()],
        failovers: (0..2).map(|_| None).collect(),
        broke_after_scan: None,
        races: (0..2).map(|_| None).collect(),
        copies: vec![Default::default(); 2],
        held: crate::coordinator::ResultMemory::default().hold(),
    };
    let run = StreamRun {
        query,
        fanout,
        collector: StreamCollector::new(query.k, query.collect),
        completion: StreamCompletion::new(2, |_| None, None),
        together: Together::new(
            2,
            (query.widens_together(2))
                .then(|| crate::coordinator::stream_transport::widen_offer(query.k, 1_000, None))
                .as_ref(),
        ),
        known: CoordinatorServiceImpl::filter_known(query.filters, None),
        identity_limits: None,
        scoring_fingerprint: None,
        started: std::time::Instant::now(),
    };
    (run, Shards { replies, requests })
}

fn identity(key: &[u8]) -> DocumentIdentity {
    DocumentIdentity {
        document_key: key.to_vec(),
        version: 1,
        chunk_ordinal: None,
    }
}

fn one_row(id: u64, score: f32, key: &[u8]) -> StreamSearchResponse {
    let mut hits = id.to_le_bytes().to_vec();
    hits.extend(score.to_le_bytes());
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Batch(StreamSearchBatch {
            hits,
            identities: vec![identity(key)],
            ..Default::default()
        })),
    }
}

fn certified_scan(emitted: u64) -> StreamSearchResponse {
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Summary(
            StreamSearchSummary {
                status: QueryStatus::Success as i32,
                emitted,
                scoring_fingerprint: "test-space".into(),
                ..Default::default()
            },
        )),
    }
}

/// Shard B: its one row scores `score`. It finishes its scan, emitting
/// nothing, only once a floor above that score has reached it, and tells
/// the test which floor that was.
async fn prune_below_the_floor(
    mut requests: mpsc::Receiver<StreamSearchRequest>,
    replies: ShardReplies,
    score: f32,
    pruned: oneshot::Sender<f32>,
) {
    while let Some(request) = requests.recv().await {
        let Some(stream_search_request::Payload::FloorUpdate(update)) = request.payload else {
            continue;
        };
        if update.floor > score {
            replies
                .send((CopyTag::first(1), Ok(Some(certified_scan(0)))))
                .await
                .unwrap();
            pruned.send(update.floor).unwrap();
            return;
        }
    }
}

fn scoped(allow_partial: bool) -> CoordinatorServiceImpl {
    let asks = RequestAsks {
        allow_partial_results: Some(allow_partial),
        shard_timeout_ms: Some(SHARD_TIMEOUT.as_millis() as u32),
        ..Default::default()
    };
    CoordinatorServiceImpl::new(vec![SHARD_A.into(), SHARD_B.into()])
        .enter_request(asks, None)
        .unwrap()
        .expect("a fresh coordinator serves no request yet")
}

/// `run` belongs to the request of `coordinator`, whose record then has its failures.
fn in_the_request(run: &mut StreamRun<'_>, coordinator: &CoordinatorServiceImpl) {
    run.fanout.scope.clone_from(&coordinator.request_scope);
}

/// Shard A emits 0.95 and falls silent, shard B prunes its 0.90 on the
/// floor that row raised, and then nothing happens until the test advances
/// the clock by the shard timeout. Returns the run's result and how long
/// the query took on that clock.
async fn run_until_shard_a_times_out(
    coordinator: &CoordinatorServiceImpl,
) -> (Result<StreamRunResult, Status>, Duration, Shards) {
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "kept-row",
        vector: &[1.0],
        k: 1,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    let (mut run, mut shards) = two_shard_run(query);
    let (pruned_tx, pruned_rx) = oneshot::channel();
    let shard_b = shards.requests.remove(1);
    let shard_b = tokio::spawn(prune_below_the_floor(
        shard_b,
        shards.replies.clone(),
        0.90,
        pruned_tx,
    ));
    let row = one_row(7, 0.95, b"doc-7");
    shards
        .replies
        .send((CopyTag::first(0), Ok(Some(row))))
        .await
        .unwrap();
    let started = tokio::time::Instant::now();
    let collect = async {
        run.collect(coordinator).await?;
        run.finish(coordinator).await
    };
    let clock = async {
        let floor = pruned_rx.await.expect("shard B pruned on a floor");
        assert_eq!(floor.to_bits(), 0.95_f32.next_down().to_bits());
        assert_eq!(started.elapsed(), Duration::ZERO, "no time has passed");
        tokio::time::advance(SHARD_TIMEOUT).await;
    };
    let (result, ()) = tokio::join!(collect, clock);
    shard_b.await.unwrap();
    (result, started.elapsed(), shards)
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_times_out_after_pruning_another_keeps_its_row_in_a_warn_answer() {
    let coordinator = scoped(true);
    let (result, took, mut shards) = run_until_shard_a_times_out(&coordinator).await;
    let result = result.expect("the request accepts a partial answer");
    assert_eq!(
        took, SHARD_TIMEOUT,
        "only the shard timeout ended the query"
    );
    assert_eq!(
        result.hits,
        vec![ScoredHit {
            vector_id: 7,
            score: 0.95,
            parent_id: 0,
            identity: Some(identity(b"doc-7")),
            rerank_candidate: None,
            ..Default::default()
        }],
        "the row that pruned shard B stays in the answer"
    );
    assert_eq!(result.floors_sent, 1);
    let statuses: Vec<i32> = result.summaries.iter().map(|s| s.status).collect();
    assert_eq!(
        statuses,
        vec![QueryStatus::Warn as i32, QueryStatus::Success as i32]
    );
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Warn);
    assert_eq!(
        outcome.coverage,
        QueryCoverage {
            shards_planned: 2,
            shards_complete: 1,
            shards_partial: 1,
            shards_missing: 0,
            timed_out: true,
        }
    );
    assert_eq!(
        outcome.issues,
        vec![QueryIssue {
            reason: QueryIssueReason::ShardTimeout as i32,
            stage: QueryStage::Dense as i32,
            shard: Some(0),
            target: SHARD_A.into(),
            detail: "vector stream exceeded the shard timeout".into(),
            rows_retained: 1,
        }]
    );
    let kept = coordinator.kept_identities(&mut vec![7]).unwrap();
    assert_eq!(kept[&7], Some(identity(b"doc-7")));
    // Shard A was told the floor its own row raised, and then to stop.
    let mut told = Vec::new();
    while let Ok(request) = shards.requests[0].try_recv() {
        told.push(request.payload.unwrap());
    }
    assert!(matches!(
        told.as_slice(),
        [
            stream_search_request::Payload::FloorUpdate(_),
            stream_search_request::Payload::Stop(_)
        ]
    ));
}

#[tokio::test(start_paused = true)]
async fn a_request_that_refuses_a_partial_answer_fails_when_the_shard_times_out() {
    let coordinator = scoped(false);
    let (result, took, _shards) = run_until_shard_a_times_out(&coordinator).await;
    let error = result
        .err()
        .expect("a strict request has no partial answer");
    assert_eq!(took, SHARD_TIMEOUT);
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(error.message().starts_with("shard 0 failed: "));
    assert!(error
        .message()
        .contains("vector stream exceeded the shard timeout"));
    assert_eq!(
        crate::query_status::failure_issue(&error).reason,
        QueryIssueReason::ShardTimeout as i32
    );
}

#[tokio::test(start_paused = true)]
async fn a_shard_error_that_is_not_about_availability_fails_even_a_lenient_request() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "fatal",
        vector: &[1.0],
        k: 1,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    for fatal in [
        Status::permission_denied("document grant refused"),
        Status::invalid_argument("filter does not compile"),
        Status::failed_precondition("scoring fingerprint mismatch"),
        Status::data_loss("bad page"),
    ] {
        let (mut run, shards) = two_shard_run(query);
        let row = one_row(7, 0.95, b"doc-7");
        shards
            .replies
            .send((CopyTag::first(0), Ok(Some(row))))
            .await
            .unwrap();
        shards
            .replies
            .send((CopyTag::first(1), Err(fatal.clone())))
            .await
            .unwrap();
        let error = run.collect(&coordinator).await.unwrap_err();
        assert_eq!(error.code(), fatal.code());
        assert!(error.message().starts_with("shard 1 failed: "));
    }
    let outcome = coordinator.request_outcome().unwrap();
    assert!(outcome.issues.is_empty(), "nothing was left out");
}

const LANE: usize = 512;
const FLOOD: usize = 20_000;

/// Shard A never ends its scan: whenever it runs it fills the lane with
/// rows, until it has sent `FLOOD` of them. Says when the lane is full for
/// the first time and counts what it sent.
async fn flood_the_lane(
    replies: ShardReplies,
    full: oneshot::Sender<()>,
    sent: Arc<std::sync::atomic::AtomicUsize>,
) {
    let mut full = Some(full);
    let mut next = 0u64;
    while (next as usize) < FLOOD {
        let row = one_row(next, 0.5, &next.to_le_bytes());
        if replies.try_send((CopyTag::first(0), Ok(Some(row)))).is_ok() {
            next += 1;
            sent.store(next as usize, std::sync::atomic::Ordering::Relaxed);
            continue;
        }
        if let Some(full) = full.take() {
            full.send(()).unwrap();
        }
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_keeps_sending_rows_past_the_shard_timeout_has_timed_out() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "flood",
        vector: &[1.0],
        k: 1,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    let (mut run, shards) = two_shard_run_over(query, LANE);
    let done = certified_scan(0);
    shards
        .replies
        .send((CopyTag::first(1), Ok(Some(done))))
        .await
        .unwrap();
    let (full_tx, full_rx) = oneshot::channel();
    let sent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let shard_a = tokio::spawn(flood_the_lane(
        shards.replies.clone(),
        full_tx,
        Arc::clone(&sent),
    ));
    let collect = async {
        run.collect(&coordinator).await?;
        let sent = sent.load(std::sync::atomic::Ordering::Relaxed);
        run.finish(&coordinator).await.map(|_| sent)
    };
    let clock = async {
        full_rx.await.expect("shard A filled the lane");
        tokio::time::advance(SHARD_TIMEOUT).await;
    };
    let (sent, ()) = tokio::join!(collect, clock);
    shard_a.abort();
    let sent = sent.expect("the request accepts a partial answer");
    assert!(
        sent < FLOOD,
        "the query read all {sent} rows of a shard that had timed out"
    );
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Warn);
    assert_eq!(
        outcome.coverage,
        QueryCoverage {
            shards_planned: 2,
            shards_complete: 1,
            shards_partial: 1,
            shards_missing: 0,
            timed_out: true,
        }
    );
    assert_eq!(
        outcome.issues[0].reason,
        QueryIssueReason::ShardTimeout as i32
    );
}

#[tokio::test(start_paused = true)]
async fn a_certificate_that_was_delivered_before_the_shard_timeout_counts() {
    let coordinator = scoped(true);
    let filters = RequestFilters::default();
    let query = StreamQuery {
        request_id: "delivered",
        vector: &[1.0],
        k: 1,
        initial_floor: None,
        filters: &filters,
        collect: Collect::Rows,
    };
    let (mut run, shards) = two_shard_run(query);
    let collect = async {
        run.collect(&coordinator).await?;
        run.finish(&coordinator).await
    };
    tokio::pin!(collect);
    tokio::select! {
        biased;
        _ = &mut collect => panic!("no shard has answered yet"),
        () = std::future::ready(()) => {}
    }
    // Both certificates are in the lane when the shard timeout passes, and
    // the query runs again only after it has.
    for shard in 0..2 {
        let done = certified_scan(0);
        shards
            .replies
            .try_send((CopyTag::first(shard), Ok(Some(done))))
            .unwrap();
    }
    tokio::time::sleep(SHARD_TIMEOUT + Duration::from_millis(1)).await;
    collect
        .await
        .expect("both shards had certified their scans");
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Success);
    assert!(outcome.issues.is_empty(), "{:?}", outcome.issues);
}
