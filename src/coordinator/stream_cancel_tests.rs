//! Stream cancellation, topology, and identity exchange checks.

use super::*;
use crate::coordinator::stream_transport::{CopyDelivery, CopyTag, ShardDeadline};

mod first_ids;
mod topology;
mod withheld_freeze;

type ShardReplies = mpsc::Sender<CopyDelivery>;

type MergedLane = mpsc::Receiver<CopyDelivery>;
type UdpLane = ((u64, std::net::SocketAddr), Arc<std::net::UdpSocket>);

/// A one-shard fan-out with no read barrier and no response reader.
fn fanout_over(
    merged_rx: MergedLane,
    request_tx: mpsc::Sender<StreamSearchRequest>,
    udp: Option<UdpLane>,
) -> StreamFanout {
    let (lane, udp_socket) = udp.unzip();
    StreamFanout {
        admission: None,
        receipt_by: tokio::time::Instant::now(),
        readers: tokio::task::JoinSet::new(),
        reader_aborts: vec![None],
        merged_rx,
        floor_txs: vec![Some(request_tx)],
        udp_lanes: vec![lane],
        udp_socket,
        udp_key: None,
        udp_seq: Arc::new(std::sync::atomic::AtomicU32::new(0)),
        scope: None,
        addresses: vec![String::new(); 2],
        failovers: vec![None],
        broke_after_scan: None,
        races: vec![None],
        copies: vec![Default::default()],
        held: crate::coordinator::ResultMemory::default().hold(),
    }
}

fn identity_fanout() -> (
    StreamFanout,
    ShardReplies,
    mpsc::Receiver<StreamSearchRequest>,
) {
    let (tx, rx) = mpsc::channel(8);
    let (request_tx, request_rx) = mpsc::channel(1);
    (fanout_over(rx, request_tx, None), tx, request_rx)
}

/// One child per lane: answer the identity request with one row and the
/// scan summary, then wait for Stop.
fn spawn_identity_children(
    tx: &ShardReplies,
    scan: &StreamSearchSummary,
    lanes: [mpsc::Receiver<StreamSearchRequest>; 2],
) -> tokio::task::JoinSet<()> {
    let mut children = tokio::task::JoinSet::new();
    for (shard, mut requests) in lanes.into_iter().enumerate() {
        let tx = tx.clone();
        let scan = scan.clone();
        children.spawn(async move {
            requests.recv().await.unwrap();
            let row = crate::pb::StreamIdentity {
                vector_id: 100 + shard as u64,
                identity: Some(crate::pb::DocumentIdentity {
                    document_key: vec![shard as u8; 32],
                    version: 7,
                    chunk_ordinal: None,
                }),
                rerank_candidate: None,
            };
            let response = StreamSearchResponse {
                payload: Some(stream_search_response::Payload::Identities(
                    crate::pb::StreamIdentities { rows: vec![row] },
                )),
            };
            assert!(prost::Message::encoded_len(&response) < 64);
            tx.send((CopyTag::first(shard), Ok(Some(response))))
                .await
                .unwrap();
            tx.send((
                CopyTag::first(shard),
                Ok(Some(StreamSearchResponse {
                    payload: Some(stream_search_response::Payload::Summary(scan)),
                })),
            ))
            .await
            .unwrap();
            while let Some(request) = requests.recv().await {
                if matches!(
                    request.payload,
                    Some(stream_search_request::Payload::Stop(_))
                ) {
                    break;
                }
            }
        });
    }
    children
}

#[tokio::test]
async fn identity_budget_applies_to_the_combined_reply_from_multiple_children() {
    let (mut fanout, tx, first) = identity_fanout();
    let (second_tx, second) = mpsc::channel(1);
    fanout.floor_txs.push(Some(second_tx));
    fanout.udp_lanes.push(None);
    fanout.reader_aborts.push(None);
    fanout.failovers.push(None);
    fanout.races.push(None);
    fanout.copies.push(Default::default());
    let scan = StreamSearchSummary {
        status: crate::pb::QueryStatus::Success as i32,
        emitted: 1,
        ..Default::default()
    };
    let mut children = spawn_identity_children(&tx, &scan, [first, second]);
    let hits = [
        MergedHit {
            shard: 0,
            vector_id: 100,
            score: 1.0,
        },
        MergedHit {
            shard: 1,
            vector_id: 101,
            score: 1.0,
        },
    ];
    let limits = crate::pb::StreamIdentityLimits {
        max_rows: 2,
        max_response_bytes: 64,
        timeout_ms: 1000,
    };
    let error = fanout
        .resolve_identities(
            &hits,
            &[Some(scan.clone()), Some(scan)],
            &mut [None, None],
            &limits,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    assert!(error.message().contains("combined"));
    while let Some(done) = children.join_next().await {
        done.unwrap();
    }
}

#[tokio::test]
async fn completed_fanout_releases_a_peer_that_never_closes_its_response() {
    let (mut fanout, _tx, _requests) = identity_fanout();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (retained, released) = tokio::sync::oneshot::channel::<()>();
    fanout.readers.spawn(async move {
        let _retained = retained;
        let _ = started.send(());
        std::future::pending::<()>().await;
    });
    ready.await.unwrap();
    fanout.mark_completed(0);
    drop(fanout);
    assert!(tokio::time::timeout(Duration::from_secs(1), released)
        .await
        .expect("terminal completion must release response readers")
        .is_err());
}

#[tokio::test]
async fn identity_timeout_is_bounded_even_when_the_request_lane_is_full() {
    let (mut fanout, _tx, mut requests) = identity_fanout();
    let limits = crate::pb::StreamIdentityLimits {
        max_rows: 1,
        max_response_bytes: 1024,
        timeout_ms: 10,
    };
    let scan = StreamSearchSummary {
        status: crate::pb::QueryStatus::Success as i32,
        ..Default::default()
    };
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        fanout.resolve_identities(&[], &[Some(scan)], &mut [None], &limits),
    )
    .await
    .expect("error cleanup must not wait forever behind the unanswered selection");
    assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
    assert!(matches!(
        requests.recv().await.unwrap().payload,
        Some(stream_search_request::Payload::ResolveIdentities(_))
    ));
    assert!(requests.recv().await.is_none());
}

#[tokio::test]
async fn identity_exchange_rejects_wrong_ids_missing_or_changed_certificates_and_early_close() {
    let scan = StreamSearchSummary {
        status: crate::pb::QueryStatus::Success as i32,
        emitted: 1,
        ..Default::default()
    };
    let rows = |id| StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Identities(
            crate::pb::StreamIdentities {
                rows: vec![crate::pb::StreamIdentity {
                    vector_id: id,
                    identity: None,
                    rerank_candidate: None,
                }],
            },
        )),
    };
    let summary = |scan| StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Summary(scan)),
    };
    let cases = [
        (vec![Some(rows(999))], tonic::Code::Internal),
        (
            vec![Some(summary(scan.clone()))],
            tonic::Code::FailedPrecondition,
        ),
        (
            vec![
                Some(rows(100)),
                Some(summary(StreamSearchSummary {
                    emitted: 2,
                    ..scan.clone()
                })),
            ],
            tonic::Code::FailedPrecondition,
        ),
        (vec![Some(rows(100)), None], tonic::Code::Internal),
        (
            vec![Some(rows(100)), Some(rows(100))],
            tonic::Code::Internal,
        ),
    ];
    for (messages, expected) in cases {
        let (mut fanout, tx, mut requests) = identity_fanout();
        let child = tokio::spawn(async move {
            let request = requests.recv().await.unwrap();
            assert!(matches!(
                request.payload,
                Some(stream_search_request::Payload::ResolveIdentities(_))
            ));
            for message in messages {
                tx.send((CopyTag::first(0), Ok(message))).await.unwrap();
            }
            assert!(matches!(
                requests.recv().await.unwrap().payload,
                Some(stream_search_request::Payload::Stop(_))
            ));
        });
        let limits = crate::pb::StreamIdentityLimits {
            max_rows: 1,
            max_response_bytes: 1024,
            timeout_ms: 1000,
        };
        let hit = MergedHit {
            shard: 0,
            vector_id: 100,
            score: 1.0,
        };
        assert_eq!(
            fanout
                .resolve_identities(&[hit], &[Some(scan.clone())], &mut [None], &limits)
                .await
                .unwrap_err()
                .code(),
            expected
        );
        child.await.unwrap();
    }
}

#[test]
fn in_process_mode_has_no_network_fallback_or_udp_lane() {
    let coordinator = CoordinatorServiceImpl::with_local_nodes(Vec::new());
    assert!(!coordinator.allows_network());
    let error = coordinator
        .node_client("http://must-not-resolve.invalid:50051")
        .expect_err("a missing in-process link must not dial");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(coordinator.floor_socket().is_none());
    assert!(coordinator
        .floor_target("must-not-resolve.invalid:50051")
        .is_none());
}

#[tokio::test]
async fn cancellation_uses_typed_udp_then_authoritative_grpc_stop() {
    let udp_rx = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target = udp_rx.local_addr().unwrap();
    let udp_tx = Arc::new(std::net::UdpSocket::bind("127.0.0.1:0").unwrap());
    udp_tx.set_nonblocking(true).unwrap();

    let (request_tx, mut request_rx) = mpsc::channel(1);
    let (_merged_tx, merged_rx) = mpsc::channel(1);
    let token = 0x0A11_CE11_u64;
    let mut fanout = fanout_over(merged_rx, request_tx, Some(((token, target), udp_tx)));

    fanout.cancel().await;

    let request = request_rx.recv().await.expect("authoritative Stop");
    assert!(matches!(
        request.payload,
        Some(stream_search_request::Payload::Stop(_))
    ));
    assert!(
        request_rx.recv().await.is_none(),
        "request stream must close"
    );

    let mut frame = [0u8; crate::stream_signal::FRAME_LEN];
    let (len, _) = tokio::time::timeout(Duration::from_secs(1), udp_rx.recv_from(&mut frame))
        .await
        .expect("UDP cancel timed out")
        .unwrap();
    assert_eq!(len, crate::stream_signal::FRAME_LEN);
    assert_eq!(
        crate::stream_signal::decode(&frame),
        Some(crate::stream_signal::StreamSignal::Cancel { token })
    );
}

#[tokio::test]
async fn dropping_an_unfinished_fanout_still_stops_both_lanes() {
    let udp_rx = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target = udp_rx.local_addr().unwrap();
    let udp_tx = Arc::new(std::net::UdpSocket::bind("127.0.0.1:0").unwrap());
    udp_tx.set_nonblocking(true).unwrap();

    let (request_tx, mut request_rx) = mpsc::channel(1);
    let (_merged_tx, merged_rx) = mpsc::channel(1);
    let token = 0x0D09_CE11_u64;
    drop(fanout_over(
        merged_rx,
        request_tx,
        Some(((token, target), udp_tx)),
    ));

    let request = tokio::time::timeout(Duration::from_secs(1), request_rx.recv())
        .await
        .expect("gRPC Stop task timed out")
        .expect("authoritative Stop");
    assert!(matches!(
        request.payload,
        Some(stream_search_request::Payload::Stop(_))
    ));

    let mut frame = [0u8; crate::stream_signal::FRAME_LEN];
    let (len, _) = tokio::time::timeout(Duration::from_secs(1), udp_rx.recv_from(&mut frame))
        .await
        .expect("UDP cancel timed out")
        .unwrap();
    assert_eq!(len, crate::stream_signal::FRAME_LEN);
    assert_eq!(
        crate::stream_signal::decode(&frame),
        Some(crate::stream_signal::StreamSignal::Cancel { token })
    );
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_fails_or_stays_silent_on_a_fan_out_is_marked_in_the_health_record() {
    use crate::pb::QueryIssueReason::{ShardTimeout, ShardUnavailable};
    let addrs = ["http://10.0.0.7:9000", "http://10.0.0.8:9000"];
    let coordinator = CoordinatorServiceImpl::new(addrs.map(String::from).to_vec());
    let request = coordinator
        .enter_request(Default::default(), None)
        .unwrap()
        .expect("the coordinator serves no request yet");
    let standing = || addrs.map(|addr| coordinator.health.standing(addr));
    let two_shards = || {
        let (mut fanout, tx, first) = identity_fanout();
        let (second_tx, second) = mpsc::channel(1);
        fanout.floor_txs.push(Some(second_tx));
        fanout.udp_lanes.push(None);
        fanout.reader_aborts.push(None);
        fanout.races.push(None);
        fanout.copies.push(Default::default());
        fanout.scope = request.request_scope.clone();
        (fanout, tx, [first, second])
    };
    let scan = StreamSearchSummary {
        status: crate::pb::QueryStatus::Success as i32,
        ..Default::default()
    };

    let (mut fanout, tx, _lanes) = two_shards();
    tx.send((CopyTag::first(1), Err(Status::unavailable("away"))))
        .await
        .unwrap();
    let error = fanout.next_message(&[None, None], true).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(standing(), [None, Some(ShardUnavailable)]);
    // At the deadline of a scan, a shard without a summary was scanning.
    let soon = tokio::time::Instant::now() + Duration::from_secs(1);
    let scanned = [None, Some(scan.clone())];
    let error = fanout
        .next_message_by(&mut ShardDeadline::new(soon), &scanned, true)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(standing(), [Some(ShardTimeout), Some(ShardUnavailable)]);

    // An identity exchange nobody answers. Only a shard that was asked has
    // not answered it: not one that was through before, and not one the
    // exchange never came to ask behind a lane that takes no request.
    let seen_well = || {
        for addr in addrs {
            coordinator.health.probe_ok(addr);
            coordinator.health.query_ok(addr);
        }
    };
    let limits = crate::pb::StreamIdentityLimits {
        max_rows: 1,
        max_response_bytes: 1024,
        timeout_ms: 10,
    };
    let scans = [Some(scan.clone()), Some(scan)];
    for (asked, late) in [
        (1, [None, Some(ShardTimeout)]),
        (0, [Some(ShardTimeout), None]),
    ] {
        seen_well();
        let (mut fanout, _tx, _lanes) = two_shards();
        match asked {
            1 => fanout.mark_completed(0),
            _ => {
                let full = fanout.floor_txs[0].as_ref().expect("an open lane");
                full.try_send(StreamSearchRequest::default()).unwrap();
            }
        }
        let mut terminal = [None, None];
        let unanswered = fanout.resolve_identities(&[], &scans, &mut terminal, &limits);
        let error = unanswered.await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(standing(), late, "shard {asked} was asked");
    }
}

/// A failure already queued when the shard timeout passes ends the query
/// with its own code and marks only its own shard so; the others were
/// still scanning, and are marked late.
#[tokio::test(start_paused = true)]
async fn a_failure_queued_at_the_shard_timeout_marks_only_its_own_shard() {
    use crate::pb::QueryIssueReason::{ShardTimeout, ShardUnavailable};
    let addrs = ["http://10.0.0.7:9000", "http://10.0.0.8:9000"];
    let coordinator = CoordinatorServiceImpl::new(addrs.map(String::from).to_vec());
    let request = coordinator
        .enter_request(Default::default(), None)
        .unwrap()
        .expect("the coordinator serves no request yet");
    let (mut fanout, tx, _lane) = identity_fanout();
    let (second_tx, _second) = mpsc::channel(1);
    fanout.floor_txs.push(Some(second_tx));
    fanout.udp_lanes.push(None);
    fanout.reader_aborts.push(None);
    fanout.races.push(None);
    fanout.copies.push(Default::default());
    fanout.scope = request.request_scope.clone();
    tx.send((
        CopyTag::first(1),
        Err(Status::unavailable("queued at the deadline")),
    ))
    .await
    .unwrap();
    let passed = &mut ShardDeadline::new(tokio::time::Instant::now());
    let error = fanout
        .next_message_by(passed, &[None, None], true)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    let standing = addrs.map(|addr| coordinator.health.standing(addr));
    assert_eq!(standing, [Some(ShardTimeout), Some(ShardUnavailable)]);
}

/// At the shard timeout, the deliveries that were already queued are read,
/// a failure among them with its own code. One that arrives after the
/// deadline is not: a shard that never stops sending has timed out.
#[tokio::test(start_paused = true)]
async fn at_the_shard_timeout_only_the_deliveries_already_queued_count() {
    let now = tokio::time::Instant::now();
    let row = || (CopyTag::first(0), Ok(Some(StreamSearchResponse::default())));
    let (mut fanout, tx, _lane) = identity_fanout();
    let deadline = &mut ShardDeadline::new(now);
    for _ in 0..2 {
        tx.send(row()).await.unwrap();
    }
    for _ in 0..2 {
        let read = fanout.next_message_by(deadline, &[None], true).await;
        assert!(read.unwrap().is_some(), "a delivery queued at the deadline");
        tx.send(row()).await.unwrap();
    }
    let late = fanout.next_message_by(deadline, &[None], true).await;
    assert_eq!(late.unwrap_err().code(), tonic::Code::DeadlineExceeded);

    let (mut fanout, tx, _lane) = identity_fanout();
    let failed = Status::unavailable("a failure already queued");
    tx.send((CopyTag::first(0), Err(failed))).await.unwrap();
    let deadline = &mut ShardDeadline::new(now);
    let read = fanout.next_message_by(deadline, &[None], true).await;
    assert_eq!(read.unwrap_err().code(), tonic::Code::Unavailable);
}

#[tokio::test(start_paused = true)]
async fn a_close_after_the_certificate_ends_only_a_stream_that_ends_at_its_summary() {
    let scanned = [Some(StreamSearchSummary::default())];
    for (ends_at_summary, whole) in [(true, true), (false, false)] {
        let (mut fanout, tx, _lane) = identity_fanout();
        tx.send((CopyTag::first(0), Ok(None))).await.unwrap();
        let read = fanout.next_message(&scanned, ends_at_summary).await;
        assert_eq!(read.is_ok(), whole, "{read:?}");
    }
}
