//! What the streams that wait for a bar keep alive while their shard goes on
//! being written and compacted.

use std::sync::Weak;

use super::*;
use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::node::{backlog, BacklogRx, StreamBacklog};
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
    answers: BacklogRx<StreamSearchResponse>,
    /// The id and the bits of the score of every row sent so far.
    rows: Vec<(u64, u32)>,
}

/// What a caller that takes rows before it has told a bar offers, and one
/// that does not.
fn offer(rows_before_bar: bool) -> Option<StreamWidenOffer> {
    Some(StreamWidenOffer {
        max_wait_ms: 600_000,
        best_scores: DEPTH,
        rows_before_bar,
        first_depth: None,
    })
}

impl Stream {
    /// A stream that has paused its walks and waits for a bar.
    async fn waiting(node: &NodeServiceImpl) -> Self {
        Self::waiting_as(node, true).await
    }

    /// [`Self::waiting`], of a caller that takes rows before its bar or not.
    async fn waiting_as(node: &NodeServiceImpl, rows_before_bar: bool) -> Self {
        let mut last = None;
        for seed in 0..40 {
            let vector = on_side(1, -1.0, 0xFA2_0000 + seed);
            let mut stream = Self::open(node, vector, offer(rows_before_bar)).await;
            match stream.next().await {
                Outbound::Unsettled(_) => return stream,
                Outbound::Summary(summary) => last = Some(summary),
                other => panic!("neither paused nor done: {other:?}"),
            }
        }
        panic!("no walk pauses: {last:?}");
    }

    async fn open(
        node: &NodeServiceImpl,
        vector: Vec<f32>,
        widen_together: Option<StreamWidenOffer>,
    ) -> Self {
        let (leg, inbound) = mpsc::channel(2);
        let (tx, answers) = backlog(&StreamBacklog::default());
        let start = StartStreamSearch {
            vector_field: "vector".into(),
            embedding_model: crate::harness::TEST_MODEL.into(),
            vector,
            candidate_depth: Some(DEPTH),
            widen_together,
            ..Default::default()
        };
        let payload = Some(Inbound::Start(start));
        leg.send(Ok(StreamSearchRequest { payload })).await.unwrap();
        let inbound = ReceiverStream::new(inbound);
        tokio::spawn(drive_stream_search(inbound, tx, node.stream_driver()));
        Self {
            leg,
            answers,
            rows: Vec::new(),
        }
    }

    /// What the shard says next, beside rows.
    async fn next(&mut self) -> Outbound {
        loop {
            let answer = tokio::time::timeout(LIMIT, self.answers.recv()).await;
            let answer = answer.expect("the shard answers").expect("more to say");
            match answer.unwrap().payload.unwrap() {
                Outbound::Batch(batch) => {
                    let rows = batch.hits.as_chunks::<12>().0.iter().map(|row| {
                        let id = u64::from_le_bytes(row[..8].try_into().unwrap());
                        (id, u32::from_le_bytes(row[8..].try_into().unwrap()))
                    });
                    self.rows.extend(rows);
                }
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

/// A caller that has said the bar and does not read what the wider walk
/// finds does not hold the walk up: it ends, gives its images back while
/// newer sets come, and its answer waits complete for the reader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_walk_whose_caller_does_not_read_ends_without_waiting_for_it() {
    let (dir, node) = sealed_shard("unread");
    let mut unread = Stream::waiting(&node).await;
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
    assert!(summary.certified(), "{summary:?}");
    assert_eq!(summary.widening.unwrap().went_on, 1);
    drop(later);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Every compaction replaces the shard's one image, and streams that never
/// hear a bar keep coming. They hold on to the last two images that walks
/// paused on, and to none when their callers are gone. A stream that can be
/// kept no longer goes on alone when its caller takes the rows, and leaves
/// its first answer when not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_streams_hold_the_images_of_two_sets_of_segments_at_most() {
    for takes_rows in [false, true] {
        hold_two_sets_at_most(takes_rows).await;
    }
}

async fn hold_two_sets_at_most(takes_rows: bool) {
    let (dir, node) = sealed_shard(&format!("held-{takes_rows}"));
    let (mut past, mut waiting) = (Vec::new(), Vec::new());
    for round in 0..5 {
        let mut now = Vec::new();
        for _ in 0..3 {
            now.push(Stream::waiting_as(&node, takes_rows).await);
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
        let before = stream.rows.len();
        let Outbound::Summary(summary) = stream.next().await else {
            panic!("a wait that ends leaves the answer");
        };
        assert!(summary.certified());
        let widening = summary.widening.unwrap();
        let ended = (widening.skipped_wait_ended, widening.at_once);
        assert_eq!(ended, (u32::from(!takes_rows), u32::from(takes_rows)));
        assert_eq!(widening.skipped(), u32::from(!takes_rows));
        assert_eq!(stream.rows.len() > before, takes_rows, "its late rows");
    }
    drop(waiting);
    held(&past, &[]).await;
    std::fs::remove_dir_all(&dir).unwrap();
}

#[path = "stream_widen_outdated_tests.rs"]
mod outdated;
