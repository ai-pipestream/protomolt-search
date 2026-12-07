//! The coordinator's SPLADE fan-out, watched from the shards: every
//! shard is asked at once, each under the read version it was pinned
//! to, and a caller that goes away takes its shard calls with it.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::scratch::{scratch_path, ScratchPath};
use crate::tap::{Tap, PATIENCE};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{DeleteDocumentsRequest, ScoreSpladeRequest, TermStatsRequest};
use pipestream_search::postings::{AnalyzedDoc, AnalyzedField, Bm25Store};
use tonic::{Code, Status};

/// Each shard's SPLADE weight for term "a", by local row. Rows 0 and 201
/// tie at the top and rows 2 and 101 tie at 7.
const WEIGHTS: [[u16; 3]; 3] = [[9, 4, 7], [8, 7, 2], [6, 9, 1]];
const SHARD_SPAN: u64 = 100;

struct Shard {
    node: NodeServiceImpl,
    addr: String,
    calls: Arc<Tap>,
    server: ServerTask,
    _root: ScratchPath,
}

impl Drop for Shard {
    fn drop(&mut self) {
        self.calls.release();
        self.server.abort();
    }
}

impl Shard {
    /// Shard `shard` over its [`WEIGHTS`] row, with ScoreSplade held at the door.
    async fn start(shard: usize) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = scratch_path(&format!(
            "splade-fanout-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let stage = root.join("stage");
        std::fs::create_dir_all(&stage).unwrap();
        let mut store = Bm25Store::new();
        for (row, weight) in WEIGHTS[shard].into_iter().enumerate() {
            store.add_document(
                row as u32,
                format!("shard {shard} row {row}"),
                AnalyzedDoc {
                    fields: vec![AnalyzedField {
                        terms: vec![("a".into(), 1, Vec::new())],
                        length: 1,
                        splade: vec![("a".into(), weight)],
                        splade_scale_bits: 1.0_f32.to_bits(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            );
        }
        let bm25 = stage.join("source.bm25");
        store.save(&bm25).unwrap();
        let path = root.join("index");
        common::catalog::seal_bm25_file(&path, &bm25);
        std::fs::remove_dir_all(&stage).unwrap();
        let node = NodeServiceImpl::open(
            NodeConfig {
                slot_offset: shard as u64 * SHARD_SPAN,
                index_path: Some(path),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let calls = Tap::held("ScoreSplade");
        let service =
            NodeServiceImpl::into_server(node.clone(), pipestream_search::MAX_MESSAGE_BYTES);
        let (addr, server) = serve(calls.wrap(service)).await;
        Self {
            node,
            addr,
            calls,
            server,
            _root: root,
        }
    }

    /// The physical read version the shard reports right now.
    async fn version(&self) -> (u64, Vec<u8>) {
        let stats = NodeServiceClient::connect(self.addr.clone())
            .await
            .unwrap()
            .term_stats(TermStatsRequest {
                version_only: true,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        (stats.stats_epoch, stats.stats_incarnation)
    }
}

type Scored = Result<Vec<(u64, f32)>, Status>;

struct Fleet {
    shards: Vec<Shard>,
}

impl Fleet {
    async fn start() -> Self {
        let mut shards = Vec::new();
        for shard in 0..WEIGHTS.len() {
            shards.push(Shard::start(shard).await);
        }
        Self { shards }
    }

    /// Start a top-`k` SPLADE query and return once every shard holds its
    /// call at the door, none of them answered.
    async fn score_until_every_shard_is_asked(&self, k: usize) -> tokio::task::JoinHandle<Scored> {
        let coordinator =
            CoordinatorServiceImpl::new(self.shards.iter().map(|s| s.addr.clone()).collect());
        let scoring = tokio::spawn(async move {
            coordinator
                .score_splade("body", &[("a".into(), 1.0)], 0.0, k, "")
                .await
        });
        for shard in &self.shards {
            shard
                .calls
                .until("its ScoreSplade call", |calls| calls.arrived == 1)
                .await;
        }
        for shard in &self.shards {
            assert_eq!(shard.calls.calls().dropped, 0);
        }
        scoring
    }

    fn release(&self) {
        for shard in &self.shards {
            shard.calls.release();
        }
    }
}

async fn finished(scoring: tokio::task::JoinHandle<Scored>) -> Scored {
    tokio::time::timeout(PATIENCE, scoring)
        .await
        .expect("the SPLADE query finishes once its shards answer")
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_shard_is_asked_at_once_under_its_pinned_read_version() {
    let fleet = Fleet::start().await;
    let scoring = fleet.score_until_every_shard_is_asked(4).await;
    fleet.release();
    assert_eq!(
        finished(scoring).await.unwrap(),
        [(0, 9.0), (201, 9.0), (100, 8.0), (2, 7.0)]
    );
    for shard in &fleet.shards {
        let asked: Vec<ScoreSpladeRequest> = shard.calls.requests();
        assert_eq!(asked.len(), 1);
        let (epoch, incarnation) = shard.version().await;
        assert_ne!(epoch, 0);
        assert_eq!(incarnation.len(), 32);
        assert_eq!(asked[0].expected_stats_epoch, epoch);
        assert_eq!(asked[0].expected_stats_incarnation, incarnation);
        assert_eq!(asked[0].initial_floor, 0.0);
        assert_eq!(asked[0].k, 4);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_moves_after_the_pin_refuses_the_whole_answer() {
    let fleet = Fleet::start().await;
    let scoring = fleet.score_until_every_shard_is_asked(4).await;
    let moved = &fleet.shards[1];
    let pinned = moved.version().await;
    NodeLink::local(Arc::new(moved.node.clone()))
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![SHARD_SPAN + 2],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_ne!(moved.version().await, pinned, "the delete moves the shard");
    fleet.release();
    let refused = finished(scoring).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused.message().contains("query data changed"),
        "{}",
        refused.message()
    );
    // The moved shard itself refused the version it was asked under, and
    // the shard below it replied. The shard above it replied or was
    // dropped unanswered: the refusal does not wait for it.
    let answers: Vec<_> = fleet.shards.iter().map(|s| s.calls.answers()).collect();
    assert!(matches!(&answers[0][..], [None]), "{:?}", answers[0]);
    let [Some(stale)] = &answers[1][..] else {
        panic!("the moved shard answered a version it no longer holds: {answers:?}");
    };
    assert_eq!(stale.code(), Code::FailedPrecondition);
    assert!(
        stale.message().starts_with("stale stats epoch"),
        "{}",
        stale.message()
    );
    assert!(answers[2].iter().all(Option::is_none), "{:?}", answers[2]);
}

/// How many times each answer order is played. The test decides which
/// shard answers first, not which answer the coordinator reads first, so
/// one round can let a coordinator that returns the first refusal it
/// reads through; these many do not.
const ROUNDS: usize = 12;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_refusal_returned_is_the_lowest_shards_whichever_answers_first() {
    for round in 0..ROUNDS {
        let fleet = Fleet::start().await;
        let scoring = fleet.score_until_every_shard_is_asked(4).await;
        for refusing in [0, 2] {
            fleet.shards[refusing]
                .calls
                .refuse_with(Status::data_loss(format!("shard {refusing} refuses")));
        }
        // Shard 1 never answers: the lowest refusal does not wait for it.
        // Once shard 0 has refused, the coordinator may drop the call to
        // shard 2 before shard 2 answers it.
        for (step, answering) in [[0, 2], [2, 0]][round % 2].into_iter().enumerate() {
            let calls = &fleet.shards[answering].calls;
            calls.release();
            let after_shard_0 = step == 1 && answering == 2;
            calls
                .until("its refusal sent", |calls| {
                    calls.answered == 1 || (after_shard_0 && calls.dropped == 1)
                })
                .await;
        }
        let refused = finished(scoring).await.unwrap_err();
        assert_eq!(refused.code(), Code::DataLoss, "{}", refused.message());
        assert!(
            refused.message().contains("shard 0 refuses"),
            "round {round}: {}",
            refused.message()
        );
        fleet.shards[1]
            .calls
            .until("its unanswered call dropped", |calls| calls.dropped == 1)
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_the_caller_aborts_every_shard_call_in_flight() {
    let fleet = Fleet::start().await;
    let scoring = fleet.score_until_every_shard_is_asked(4).await;
    scoring.abort();
    assert!(scoring.await.unwrap_err().is_cancelled());
    for shard in &fleet.shards {
        shard
            .calls
            .until("its call dropped", |calls| calls.dropped == 1)
            .await;
        assert_eq!(shard.calls.calls().arrived, 1);
    }
}
