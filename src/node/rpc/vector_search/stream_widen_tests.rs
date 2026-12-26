//! What the streams that wait for a bar keep alive while their shard goes on
//! being written and compacted.

use std::sync::Weak;

use super::*;
use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::pb::{AddDocumentsRequest, CompactShardRequest, StreamWidenOffer};
use crate::vector::VectorIndex;
use stream_search_request::Payload as Inbound;
use stream_search_response::Payload as Outbound;

const DIM: usize = 32;
const ROWS: usize = 3_000;
const DEPTH: u32 = 50;
const LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

/// `count` unit rows, all on one side of the space. A query from the other
/// side has its best rows far from each other, and its walk widens.
fn on_side(count: usize, side: f32, seed: u64) -> Vec<f32> {
    let mut rows = crate::harness::unit_vectors(count, DIM, seed);
    for row in rows.as_chunks_mut::<DIM>().0 {
        row[0] = side * 1.6;
        let norm = row.iter().map(|x| x * x).sum::<f32>().sqrt();
        row.iter_mut().for_each(|x| *x /= norm);
    }
    rows
}

fn append(node: &NodeServiceImpl, vectors: &[f32]) {
    let spec = body_spec();
    let analyzed = crate::analyzer::analyze_document_native("row", Some(&spec)).unwrap();
    for vector in vectors.as_chunks::<DIM>().0 {
        let document = MaterializedDocument {
            doc: AddDocumentsRequest {
                text: "row".into(),
                analysis: Some(spec.clone()),
                ..Default::default()
            },
            analyzed: analyzed.clone(),
            vector: Some(vector.to_vec()),
            stable_routing_key: None,
        };
        let mut guard = write_shard(&node.state);
        node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
            .unwrap();
    }
}

async fn delete(node: &NodeServiceImpl, row: u64) {
    let request = crate::pb::DeleteDocumentsRequest {
        doc_ids: vec![row],
        ..Default::default()
    };
    let deleted = node.delete_documents(Request::new(request)).await;
    assert_eq!(deleted.unwrap().into_inner().deleted, 1);
}

async fn compact(node: &NodeServiceImpl) {
    let node = node.clone();
    let done =
        tokio::task::spawn_blocking(move || node.compact_shard(&CompactShardRequest::default()));
    done.await.unwrap().unwrap();
}

struct Stream {
    leg: mpsc::Sender<Result<StreamSearchRequest, Status>>,
    answers: mpsc::Receiver<Result<StreamSearchResponse, Status>>,
}

impl Stream {
    /// A stream that has paused its walks and waits for a bar.
    async fn waiting(node: &NodeServiceImpl) -> Self {
        Self::waiting_with(node, 600_000, 4).await
    }

    /// [`Self::waiting`], waiting `wait_ms` for a bar, with room for
    /// `room` answers the test has not read.
    async fn waiting_with(node: &NodeServiceImpl, wait_ms: u32, room: usize) -> Self {
        let mut last = None;
        for seed in 0..40 {
            let vector = on_side(1, -1.0, 0xFA2_0000 + seed);
            let mut stream = Self::open(node, vector, wait_ms, room).await;
            match stream.next().await {
                Outbound::Unsettled(_) => return stream,
                Outbound::Summary(summary) => last = Some(summary),
                other => panic!("neither paused nor done: {other:?}"),
            }
        }
        panic!("no walk pauses: {last:?}");
    }

    async fn open(node: &NodeServiceImpl, vector: Vec<f32>, wait_ms: u32, room: usize) -> Self {
        let (leg, inbound) = mpsc::channel(2);
        let (tx, answers) = mpsc::channel(room);
        let start = StartStreamSearch {
            vector_field: "vector".into(),
            embedding_model: crate::harness::TEST_MODEL.into(),
            vector,
            candidate_depth: Some(DEPTH),
            widen_together: Some(StreamWidenOffer {
                max_wait_ms: wait_ms,
                best_scores: DEPTH,
            }),
            ..Default::default()
        };
        let payload = Some(Inbound::Start(start));
        leg.send(Ok(StreamSearchRequest { payload })).await.unwrap();
        let inbound = ReceiverStream::new(inbound);
        tokio::spawn(drive_stream_search(inbound, tx, node.stream_driver()));
        Self { leg, answers }
    }

    /// What the shard says next, beside rows.
    async fn next(&mut self) -> Outbound {
        loop {
            let answer = tokio::time::timeout(LIMIT, self.answers.recv()).await;
            let answer = answer.expect("the shard answers").expect("more to say");
            match answer.unwrap().payload.unwrap() {
                Outbound::Batch(_) => {}
                said => return said,
            }
        }
    }

    /// Tell the shard `bar`.
    async fn bar(&self, bar: Option<f32>) {
        let payload = Some(Inbound::WidenBar(crate::pb::StreamWidenBar { score: bar }));
        let request = StreamSearchRequest { payload };
        self.leg.send(Ok(request)).await.unwrap();
    }
}

/// The images of the shard's sealed segments.
fn images(node: &NodeServiceImpl) -> Vec<Weak<VectorIndex>> {
    let guard = read_shard(&node.state);
    let provider = guard.index.as_ref().unwrap().as_segmented().unwrap();
    let set = provider.snapshot();
    let images = (0..set.len()).filter_map(|segment| set.vector_arc(segment));
    images.map(Arc::downgrade).collect()
}

/// Wait until of the images of each past state only `states` are held.
async fn held(past: &[Vec<Weak<VectorIndex>>], states: &[usize]) {
    let until = std::time::Instant::now() + LIMIT;
    loop {
        let alive = |images: &Vec<Weak<_>>| images.iter().any(|it| it.strong_count() > 0);
        let held: Vec<usize> = (0..past.len()).filter(|&at| alive(&past[at])).collect();
        if held == states {
            return;
        }
        assert!(
            std::time::Instant::now() < until,
            "held {held:?}, not {states:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// A shard of one sealed segment in a new directory under `tag`.
fn sealed_shard(tag: &str) -> (std::path::PathBuf, NodeServiceImpl) {
    let name = format!("widen-{tag}-{}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let node = NodeServiceImpl::new(
        Some(VectorIndex::create(crate::hnsw::HNSW, DIM, 8).unwrap()),
        NodeConfig {
            index_path: Some(dir.join("shard.vector")),
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            wal: true,
            wal_buckets: 1,
            ..crate::harness::stated_embedding(crate::harness::TEST_MODEL, DIM)
        },
    );
    append(&node, &on_side(ROWS, 1.0, 0x71DE));
    node.flush_index().unwrap();
    (dir, node)
}

/// A walk that goes on for a caller that stops reading stops sending when
/// the shard timeout has passed since the request, and its answer says it
/// was abandoned: it does not keep its thread for as long as the caller
/// keeps the stream open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_walk_that_goes_on_for_a_caller_that_does_not_read_ends_at_the_timeout() {
    let (dir, node) = sealed_shard("unread");
    let wait = std::time::Duration::from_secs(3);
    let mut stream = Stream::waiting_with(&node, wait.as_millis() as u32, 1).await;
    stream.bar(None).await;
    tokio::time::sleep(2 * wait).await;
    let Outbound::Summary(summary) = stream.next().await else {
        panic!("the stream ends with its summary");
    };
    assert_eq!(
        summary.end_reason,
        crate::pb::StreamEndReason::Abandoned as i32,
        "{summary:?}"
    );
    assert!(!summary.certified());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A caller that has said the bar and does not read what the wider walk
/// finds holds the walk's images no longer than one that never says it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_walk_whose_caller_does_not_read_ends_once_its_images_are_outdated() {
    let (dir, node) = sealed_shard("unread-outdated");
    let mut unread = Stream::waiting_with(&node, 600_000, 1).await;
    unread.bar(None).await;
    let mut past = vec![images(&node)];
    let mut later = Vec::new();
    for round in 0..2 {
        delete(&node, round).await;
        compact(&node).await;
        past.push(images(&node));
        later.push(Stream::waiting(&node).await);
    }
    held(&past, &[1, 2]).await;
    let Outbound::Summary(summary) = unread.next().await else {
        panic!("a walk that ends says so");
    };
    assert!(!summary.certified());
    let abandoned = crate::pb::StreamEndReason::Abandoned as i32;
    assert_eq!(summary.end_reason, abandoned);
    drop(later);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Every compaction replaces the shard's one image, and streams that never
/// hear a bar keep coming. They hold on to the last two images that walks
/// paused on, and to none when their callers are gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_streams_hold_the_images_of_two_sets_of_segments_at_most() {
    let (dir, node) = sealed_shard("held");
    let (mut past, mut waiting) = (Vec::new(), Vec::new());
    for round in 0..5 {
        let mut now = Vec::new();
        for _ in 0..3 {
            now.push(Stream::waiting(&node).await);
        }
        let images = images(&node);
        assert_eq!(images.len(), 1);
        past.push(images);
        delete(&node, round).await;
        compact(&node).await;
        waiting.push(now);
        let last: Vec<usize> = (0..past.len()).rev().take(2).rev().collect();
        held(&past, &last).await;
    }
    for mut stream in waiting.remove(0) {
        let Outbound::Summary(summary) = stream.next().await else {
            panic!("a wait that ends leaves the answer");
        };
        assert!(summary.certified());
        assert_eq!(summary.widening.unwrap().skipped_wait_ended, 1);
    }
    drop(waiting);
    held(&past, &[]).await;
    std::fs::remove_dir_all(&dir).unwrap();
}
