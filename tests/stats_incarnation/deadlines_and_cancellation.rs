//! A stream whose shard is silent ends at the query deadline, and a caller
//! that goes away takes its shard calls with it. On a paused clock, which
//! moves on only when nothing here can run any more.

use super::*;
use common::in_process_node::{after, serve_in_process};
use pipestream_search::pb::{search_service_server::SearchService, *};

/// A coordinator over one node in this process, whose calls of the gate's
/// route wait at the gate.
async fn gated(gate: &Arc<RouteGate>) -> CoordinatorServiceImpl {
    let service = Replaceable::new(node(&["rust", "rust"]).await);
    *service.fetch_gate.lock().unwrap() = Some(gate.clone());
    let (link, _task) = serve_in_process(service);
    let address = "in-process://node";
    coordinator(address.into()).with_link(address, link)
}

/// What `event` came to, without any waiting: on a paused clock the first
/// millisecond passes once nothing is left that could bring the event about.
async fn at_once<T>(what: &str, event: impl std::future::Future<Output = T>) -> T {
    let event = tokio::time::timeout(Duration::from_millis(1), event).await;
    event.unwrap_or_else(|_| panic!("never happens: {what}"))
}

impl RouteGate {
    async fn all_calls_dropped(&self) {
        while self.active.load(Ordering::SeqCst) != 0 {
            self.finished.notified().await;
        }
    }
}

/// When a silent shard's calls end: a tenth of a short deadline is held back
/// so that the response is still assembled within it.
fn shard_calls_end(query_timeout_ms: u32) -> u32 {
    query_timeout_ms - query_timeout_ms / 10
}

/// `event` is the end of a stream that ran out its deadline.
fn assert_ended_by_the_deadline(event: Option<Result<QueryStreamResponse, tonic::Status>>) {
    let event = event.expect("a completion").unwrap();
    let Some(query_stream_response::Payload::Completion(done)) = event.payload else {
        panic!("a silent shard's rows cannot be told: {event:?}")
    };
    assert_eq!(done.status, FAILED);
    assert!(done.response.is_none());
    assert_eq!(done.error_code, tonic::Code::DeadlineExceeded as u32);
}

#[tokio::test(start_paused = true)]
async fn query_stream_deadline_includes_the_initial_version_probe() {
    let gate = Arc::new(RouteGate {
        route: Some("TermStats"),
        ..Default::default()
    });
    let coordinator = gated(&gate).await;
    let request = tonic::Request::new(timed_stream(Some(20)));
    let last = after(shard_calls_end(20), async {
        let stream = SearchService::query_stream(&coordinator, request).await;
        let mut events: Vec<_> = stream.unwrap().into_inner().collect().await;
        events.pop()
    });
    assert_ended_by_the_deadline(last.await);
    assert_eq!(gate.started.load(Ordering::SeqCst), 1, "the probe alone");
}

#[tokio::test(start_paused = true)]
async fn stream_identity_reads_obey_deadlines_and_client_drop_without_stalling_execution() {
    for deadline in [None, Some(500)] {
        let gate = Arc::new(RouteGate::default());
        let coordinator = gated(&gate).await;
        let request = tonic::Request::new(timed_stream(deadline));
        let stream = SearchService::query_stream(&coordinator, request).await;
        let mut stream = stream.unwrap().into_inner();
        let accepted = stream.next().await.unwrap().unwrap();
        assert!(
            matches!(accepted.payload, Some(query_stream_response::Payload::Revision(QueryStreamRevision { phase, ref hits, .. }))
            if phase == QueryStreamPhase::Accepted as i32 && hits.is_empty())
        );
        // The provisional identity read and terminal identity read must both
        // start: pausing the collector while its lookup awaits would deadlock.
        let both_reads = async {
            while gate.started.load(Ordering::SeqCst) < 2 {
                gate.entered.notified().await;
            }
        };
        at_once("execution during the provisional identity read", both_reads).await;
        if let Some(deadline) = deadline {
            // Counted from here, so the reads above took none of the time.
            assert_ended_by_the_deadline(after(shard_calls_end(deadline), stream.next()).await);
            assert!(stream.next().await.is_none());
        }
        drop(stream);
        at_once("the end of every identity RPC", gate.all_calls_dropped()).await;
        assert_eq!(
            gate.cancelled.load(Ordering::SeqCst),
            gate.started.load(Ordering::SeqCst)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn cancelling_flat_and_fused_lexical_collectors_drops_their_shard_calls() {
    for fused in [false, true] {
        let gate = Arc::new(RouteGate {
            route: Some("Bm25QueryStream"),
            ..Default::default()
        });
        let coordinator = gated(&gate).await.with_bm25_stream(true);
        let mut query = tokio::spawn(async move {
            SearchService::bm25_search(
                &coordinator,
                tonic::Request::new(Bm25SearchRequest {
                    text: "rust".into(),
                    k: 1,
                    analysis: if fused { None } else { Some(body_spec()) },
                    fields: if fused {
                        vec![QueryField {
                            field: "body".into(),
                            analysis: Some(body_spec()),
                            ..Default::default()
                        }]
                    } else {
                        vec![]
                    },
                    ..Default::default()
                }),
            )
            .await
        });
        let started = async {
            tokio::select! {
                _ = gate.entered.notified() => {},
                result = &mut query => panic!("collector exited before its gate, fused={fused}: {result:?}"),
            }
        };
        at_once("the collector's shard call", started).await;
        query.abort();
        assert!(query.await.unwrap_err().is_cancelled());
        at_once("the end of the shard RPC", gate.all_calls_dropped()).await;
        assert_eq!(gate.started.load(Ordering::SeqCst), 1);
        assert_eq!(gate.cancelled.load(Ordering::SeqCst), 1);
    }
}
