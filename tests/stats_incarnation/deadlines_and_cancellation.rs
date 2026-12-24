//! A stream whose shard is silent ends at the query deadline, and a caller
//! that goes away takes its shard calls with it.

use super::*;

#[tokio::test]
async fn query_stream_deadline_includes_the_initial_version_probe() {
    use pipestream_search::pb::{search_service_server::SearchService, *};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut sockets = Vec::new();
        loop {
            sockets.push(listener.accept().await.unwrap().0);
        }
    });
    let coordinator = coordinator(address);
    let mut stream =
        SearchService::query_stream(&coordinator, tonic::Request::new(timed_stream(Some(20))))
            .await
            .unwrap()
            .into_inner();
    let completion = tokio::time::timeout(std::time::Duration::from_secs(2), async move {
        while let Some(message) = stream.next().await {
            if let query_stream_response::Payload::Completion(done) =
                message.unwrap().payload.unwrap()
            {
                return done;
            }
        }
        panic!("missing completion");
    })
    .await
    .unwrap();
    assert_eq!(completion.status, FAILED);
    assert!(completion.response.is_none());
    assert_eq!(completion.error_code, tonic::Code::DeadlineExceeded as u32);
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn stream_identity_reads_obey_deadlines_and_client_drop_without_stalling_execution() {
    use pipestream_search::pb::{search_service_server::SearchService, *};
    for deadline in [false, true] {
        let (address, service, handle) = start(node(&["rust", "rust"]).await).await;
        let coordinator = coordinator(address);
        let gate = Arc::new(RouteGate::default());
        *service.fetch_gate.lock().unwrap() = Some(gate.clone());
        let mut stream = SearchService::query_stream(
            &coordinator,
            tonic::Request::new(timed_stream(deadline.then_some(500))),
        )
        .await
        .unwrap()
        .into_inner();
        let accepted = stream.next().await.unwrap().unwrap();
        assert!(
            matches!(accepted.payload, Some(query_stream_response::Payload::Revision(QueryStreamRevision { phase, ref hits, .. }))
            if phase == QueryStreamPhase::Accepted as i32 && hits.is_empty())
        );
        // The provisional identity read and terminal identity read must both
        // start: pausing the collector while its lookup awaits would deadlock.
        tokio::time::timeout(Duration::from_secs(3), async {
            while gate.started.load(Ordering::SeqCst) < 2 {
                gate.entered.notified().await;
            }
        })
        .await
        .expect("execution must keep running during the provisional identity read");
        if deadline {
            let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Some(query_stream_response::Payload::Completion(done)) = event.payload else {
                panic!("identity lookup emitted a hit before it completed")
            };
            assert_eq!(done.status, FAILED);
            assert!(done.response.is_none());
            assert_eq!(done.error_code, tonic::Code::DeadlineExceeded as u32);
            assert!(stream.next().await.is_none());
        }
        drop(stream);
        tokio::time::timeout(Duration::from_secs(3), async {
            while gate.active.load(Ordering::SeqCst) != 0 {
                gate.finished.notified().await;
            }
        })
        .await
        .expect("every in-flight identity RPC must be cancelled");
        assert_eq!(
            gate.cancelled.load(Ordering::SeqCst),
            gate.started.load(Ordering::SeqCst)
        );
        handle.abort();
        let _ = handle.await;
    }
}

#[tokio::test]
async fn cancelling_flat_and_fused_lexical_collectors_drops_their_shard_calls() {
    use pipestream_search::pb::{search_service_server::SearchService, *};
    for fused in [false, true] {
        let (address, service, server) = start(node(&["rust", "rust"]).await).await;
        let coordinator = coordinator(address).with_bm25_stream(true);
        let gate = Arc::new(RouteGate {
            route: Some("Bm25QueryStream"),
            ..Default::default()
        });
        *service.fetch_gate.lock().unwrap() = Some(gate.clone());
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
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::select! {
                _ = gate.entered.notified() => {},
                result = &mut query => panic!("collector exited before its gate, fused={fused}: {result:?}"),
            }
        }).await.expect("collector must start");
        query.abort();
        assert!(query.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(3), async {
            while gate.active.load(Ordering::SeqCst) != 0 {
                gate.finished.notified().await;
            }
        })
        .await
        .expect("aborted collector must cancel the outstanding shard RPC");
        assert_eq!(gate.started.load(Ordering::SeqCst), 1);
        assert_eq!(gate.cancelled.load(Ordering::SeqCst), 1);
        server.abort();
        let _ = server.await;
    }
}
