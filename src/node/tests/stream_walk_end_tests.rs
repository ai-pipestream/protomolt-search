//! A streaming walk ends by its own rule: no client frame ends it early and
//! leaves it certified complete, and a stop leaves it uncertified.

use super::*;
use prost::Message;
use std::sync::atomic::Ordering;

const DIM: usize = 16;
const ROWS: usize = 200;
/// Below every score a unit vector can have, so the raise prunes nothing.
const FLOOR: f32 = -2.0;
/// `StreamSearchRequest` field 5 with an empty body. The field is reserved,
/// so the decoder drops it and a node is handed a request with no payload.
const RESERVED_FIELD_FRAME: [u8; 2] = [0x2A, 0x00];

fn walk_node() -> Arc<NodeServiceImpl> {
    let mut index = crate::vector::VectorIndex::create(crate::hnsw::HNSW, DIM, 8).unwrap();
    index
        .add(&crate::harness::unit_vectors(ROWS, DIM, 0x249), DIM)
        .unwrap();
    index.prepare().unwrap();
    Arc::new(NodeServiceImpl::new(
        Some(index),
        crate::harness::stated_embedding(crate::harness::TEST_MODEL, DIM),
    ))
}

fn frame(payload: stream_search_request::Payload) -> StreamSearchRequest {
    StreamSearchRequest {
        payload: Some(payload),
    }
}

/// Holds the shard's write lock on its own thread until released, so a scan
/// cannot start before the test has delivered every frame.
struct ScanGate {
    release: std::sync::mpsc::Sender<()>,
    holder: std::thread::JoinHandle<()>,
}

impl ScanGate {
    fn close(node: &NodeServiceImpl) -> Self {
        let state = Arc::clone(&node.state);
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _guard = state.write().unwrap();
            locked_tx.send(()).unwrap();
            let _ = released.recv();
        });
        locked_rx.recv().unwrap();
        Self { release, holder }
    }

    fn open(self) {
        self.release.send(()).unwrap();
        self.holder.join().unwrap();
    }
}

fn raise() -> StreamSearchRequest {
    frame(stream_search_request::Payload::FloorUpdate(FloorUpdate {
        floor: FLOOR,
    }))
}

fn raised(signals: &StreamSignals) -> bool {
    f32::from_bits(signals.floor.load(Ordering::Acquire)) == FLOOR
}

fn stopped(signals: &StreamSignals) -> bool {
    signals.cancelled.load(Ordering::Acquire)
}

/// One streamed walk whose scan starts only after the node has applied the
/// frames in `before_scan`. Frames are applied in order, so `applied` reading
/// the last one proves the earlier ones landed.
async fn gated_walk(
    node: &Arc<NodeServiceImpl>,
    token: u64,
    before_scan: Vec<StreamSearchRequest>,
    applied: fn(&StreamSignals) -> bool,
) -> (Vec<u64>, StreamSearchSummary) {
    let gate = ScanGate::close(node);
    let (tx, rx) = mpsc::channel(8);
    tx.send(frame(stream_search_request::Payload::Start(
        crate::pb::StartStreamSearch {
            vector_field: "vector".into(),
            embedding_model: crate::harness::TEST_MODEL.into(),
            request_id: format!("walk-{token}"),
            vector: crate::harness::unit_vectors(1, DIM, 0x24A),
            candidate_depth: Some(64),
            floor_token: token,
            ..Default::default()
        },
    )))
    .await
    .unwrap();
    for request in before_scan {
        tx.send(request).await.unwrap();
    }
    let mut responses = crate::link::NodeLink::local(Arc::clone(node))
        .stream_search(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    loop {
        let signals = node.stream_signals.lock().unwrap().get(&token).cloned();
        if signals.is_some_and(|signals| applied(&signals)) {
            break;
        }
        tokio::task::yield_now().await;
    }
    gate.open();
    let mut ids = Vec::new();
    let mut summary = None;
    while let Some(response) = responses.message().await.unwrap() {
        match response.payload {
            Some(stream_search_response::Payload::Batch(batch)) => {
                ids.extend(
                    batch
                        .hits
                        .as_chunks::<12>()
                        .0
                        .iter()
                        .map(|record| u64::from_le_bytes(record[..8].try_into().unwrap())),
                );
            }
            Some(stream_search_response::Payload::Summary(terminal)) => summary = Some(terminal),
            _ => {}
        }
    }
    ids.sort_unstable();
    (ids, summary.expect("the stream ends with its summary"))
}

#[tokio::test]
async fn what_a_frame_of_a_reserved_field_decodes_to_cannot_end_a_walk_early() {
    let node = walk_node();
    let (all_rows, full) = gated_walk(&node, 71, vec![raise()], raised).await;
    assert!(full.certified());
    assert_eq!(all_rows.len(), ROWS, "the floor is below every row");

    let reserved = StreamSearchRequest::decode(RESERVED_FIELD_FRAME.as_slice()).unwrap();
    assert_eq!(reserved, StreamSearchRequest::default(), "no payload");
    let (rows, summary) = gated_walk(&node, 72, vec![reserved, raise()], raised).await;
    assert_eq!(
        rows, all_rows,
        "a certified walk emitted fewer rows than the same walk left alone"
    );
    assert!(summary.certified());
    assert_eq!(summary.end_reason, full.end_reason);
    assert_eq!(summary.emitted, full.emitted);
}

#[tokio::test]
async fn a_stop_abandons_the_walk_and_leaves_it_uncertified() {
    let node = walk_node();
    let stop = frame(stream_search_request::Payload::Stop(
        crate::pb::StopStreamSearch {},
    ));
    let (rows, summary) = gated_walk(&node, 73, vec![stop], stopped).await;
    assert_eq!(summary.status, crate::pb::QueryStatus::Warn as i32);
    assert_eq!(
        summary.end_reason,
        crate::pb::StreamEndReason::Abandoned as i32
    );
    assert_eq!(summary.emitted as usize, rows.len());
    assert!(rows.len() < ROWS, "a stopped walk did not score every row");
}
