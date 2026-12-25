//! A topology write freeze that is dropped while it waits behind a routed
//! mapped ingest leaves the coordinator free to change its topology.

use super::*;

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;

use pipestream_search::coordinator::TopologyRoute;
use pipestream_search::pb::{FreezeTopologyWritesResponse, RoutedIngestMappedResponse};
use tonic::{Code, Response, Status};

type RoutedIngest = tokio::task::JoinHandle<Result<RoutedIngestMappedResponse, Status>>;
type RoutedDocuments = mpsc::Sender<Result<RoutedIngestMappedRequest, Status>>;

/// Start a routed ingest that holds the write gate until the returned
/// sender is dropped. It takes the gate before it reads a document, and the
/// channel holds one, so the second send returns only once the gate is taken.
async fn hold_routed_ingest_open(
    coordinator: &CoordinatorServiceImpl,
    generation: u64,
) -> (RoutedIngest, RoutedDocuments) {
    let (documents, inbound) = mpsc::channel(1);
    let coordinator = coordinator.clone();
    let ingest = tokio::spawn(async move {
        let bind = RoutedMappedBind {
            collection: String::new(),
            required_topology_generation: generation,
            bind: Some(bind()),
        };
        coordinator
            .routed_ingest_mapped_bound(bind, ReceiverStream::new(inbound))
            .await
    });
    for i in 0..2 {
        let document = RoutedMappedDocument {
            stable_key: format!("law.v1.Case/case-{i}").into_bytes(),
            document: doc(i).encode(),
        };
        documents
            .send(Ok(RoutedIngestMappedRequest {
                payload: Some(routed_ingest_mapped_request::Payload::Document(document)),
            }))
            .await
            .expect("the ingest reads its documents");
    }
    (ingest, documents)
}

async fn freeze(
    coordinator: &CoordinatorServiceImpl,
    generation: u64,
) -> Result<Response<FreezeTopologyWritesResponse>, Status> {
    let request = Request::new(FreezeTopologyWritesRequest {
        collection: String::new(),
        required_topology_generation: generation,
    });
    SearchService::freeze_topology_writes(coordinator, request).await
}

async fn publish(
    coordinator: &CoordinatorServiceImpl,
    addr: &str,
    cutover_token: u64,
    generation: u64,
) {
    let request = Request::new(PublishTopologyRequest {
        collection: String::new(),
        placement: None,
        cutover_token,
        generation,
        shards: vec![PublishedTopologyShard {
            addr: addr.to_string(),
            replica: String::new(),
            hash_lo: 0,
            hash_hi: u64::MAX,
            has_placement: false,
            placement: 0,
            slot_offset: Some(0),
        }],
    });
    SearchService::publish_topology(coordinator, request)
        .await
        .expect("the freeze's owner publishes");
}

/// Poll `future` once: whether it is still waiting.
async fn is_waiting<F: Future>(mut future: Pin<&mut F>) -> bool {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx).is_pending())).await
}

#[tokio::test]
async fn a_freeze_dropped_behind_a_routed_ingest_leaves_no_cutover_pending() {
    let (analysis, mock) = start_mock_analysis().await;
    let (addr, node) = start_empty_node(case_node_config(analysis.clone())).await;
    seed_calibration(&addr).await;
    let coordinator = CoordinatorServiceImpl::new(vec![addr.clone()])
        .with_topology_generation(10)
        .with_bm25(Some(analysis), Default::default())
        .with_slot_offsets(vec![Some(0)])
        .unwrap()
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let reload = |generation| {
        let route = TopologyRoute {
            addr: addr.clone(),
            replica: None,
            hash_range: Some((0, u64::MAX)),
            placement: None,
            slot_offset: Some(0),
        };
        coordinator.reload_topology(generation, vec![route], None)
    };

    let (ingest, documents) = hold_routed_ingest_open(&coordinator, 10).await;
    {
        let mut waiting = std::pin::pin!(freeze(&coordinator, 10));
        assert!(is_waiting(waiting.as_mut()).await, "the ingest holds it up");
        let refusal = reload(11).unwrap_err();
        assert!(refusal.contains("frozen writes"), "{refusal}");
    }
    drop(documents);
    assert_eq!(ingest.await.unwrap().unwrap().added, 2);

    reload(11).expect("the dropped freeze holds no topology change up");
    let granted = freeze(&coordinator, 11).await.unwrap().into_inner();
    let refusal = reload(12).unwrap_err();
    assert!(refusal.contains("frozen writes"), "{refusal}");
    let second = freeze(&coordinator, 11).await.unwrap_err();
    assert_eq!(second.code(), Code::AlreadyExists, "{second}");
    let refusal = reload(12).expect_err("a refused freeze leaves the granted one in place");
    assert!(refusal.contains("frozen writes"), "{refusal}");
    publish(&coordinator, &addr, granted.cutover_token, 12).await;
    assert_eq!(coordinator.current_topology_generation(), 12);
    reload(13).expect("a published cutover is over");

    node.abort();
    mock.abort();
}
