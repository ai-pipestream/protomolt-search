//! A shard whose rows so far are documents without a vector says the same of
//! itself before and after a restart: it keeps the vector calibration it
//! got, and it refuses vectors for the documents it has sealed.

use std::path::Path;

use pipestream_search::analyzer::{analyze_batch_streams, body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, serve_node, test_embedding, unit_vectors,
};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::install_snapshot_from_request::Source;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, CompactShardRequest, DeleteDocumentsRequest,
    FlushRequest, HealthRequest, InstallSnapshotFromRequest,
};
use pipestream_search::reshard::{resolve_gen, split_logs_with, SplitRequest};
use tonic::transport::Channel;

#[path = "common/scratch.rs"]
mod scratch;
use scratch::{scratch_path, ScratchPath};

const DIM: usize = 8;

type Client = NodeServiceClient<Channel>;

fn directory(test: &str) -> ScratchPath {
    let path = scratch_path(&format!("documents-only-{test}-{}", std::process::id()));
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn config(index: &Path) -> NodeConfig {
    NodeConfig {
        index_path: Some(index.to_path_buf()),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        vector_embedding: test_embedding(DIM),
        wal: true,
        ..Default::default()
    }
}

/// The shard at `directory`, opened and served.
struct Shard {
    addr: String,
    client: Client,
}

impl Shard {
    async fn open(directory: &Path) -> Result<Self, String> {
        Self::serve(config(&directory.join("shard"))).await
    }

    async fn serve(config: NodeConfig) -> Result<Self, String> {
        let node = NodeServiceImpl::open(config, None)?;
        let (addr, _server) = serve_node(node).await;
        let client = NodeServiceClient::connect(addr.clone()).await;
        let client = client.map_err(|error| error.to_string())?;
        Ok(Self { addr, client })
    }

    async fn calibrate(&mut self) {
        let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
        let backend = embedded_backend_request(DIM, 4, &shift, &scale);
        let configured = self.client.configure_vector_backend(backend).await;
        configured.unwrap();
    }

    async fn add_documents(&mut self, count: usize) {
        let document = AddDocumentsRequest {
            text: "a document".into(),
            analysis: Some(body_spec()),
            ..Default::default()
        };
        let documents = tokio_stream::iter(vec![document; count]);
        self.client.add_documents(documents).await.unwrap();
    }

    async fn flush(&mut self) {
        self.client.flush(FlushRequest {}).await.unwrap();
    }

    /// What health says of the shard's rows and of its vectors.
    async fn says(&mut self) -> Says {
        let health = self.client.health(HealthRequest {}).await.unwrap();
        let health = health.into_inner();
        Says {
            vectors: health.num_vectors,
            exact: (health.exact_vectors_available, health.exact_vector_rows),
            documents: health.document_slots,
            live: health.live_docs,
            dim: health.dim,
            fingerprint: health.scoring_fingerprint,
        }
    }

    /// Send a vector for a document that is sealed without one: refused by
    /// name, and nothing the shard says changes.
    async fn assert_refuses_vectors(&mut self, when: &str) {
        let before = self.says().await;
        let vector = AddVectorsRequest::vectors_only(unit_vectors(1, DIM, 3), DIM as u32);
        let vector = tokio_stream::iter([vector]);
        let refused = self.client.add_vectors(vector).await.expect_err(when);
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{when}");
        let refused = refused.message();
        assert!(
            refused.contains("sealed in segments without vectors"),
            "{when}: {refused}"
        );
        assert_eq!(self.says().await, before, "{when}, after the refusal");
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Says {
    vectors: u64,
    exact: (bool, u64),
    documents: u64,
    live: u64,
    dim: u32,
    fingerprint: String,
}

/// When the shard was calibrated.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Calibrated {
    Never,
    /// And flushed before it got its first document.
    FirstAndFlushed,
    First,
    /// After its documents were sealed.
    Last,
}

/// A shard with two sealed documents and no vector.
async fn documents_alone(directory: &Path, calibrated: Calibrated) -> Shard {
    let mut shard = Shard::open(directory).await.unwrap();
    if matches!(calibrated, Calibrated::First | Calibrated::FirstAndFlushed) {
        shard.calibrate().await;
    }
    if calibrated == Calibrated::FirstAndFlushed {
        shard.flush().await;
    }
    shard.add_documents(2).await;
    shard.flush().await;
    if calibrated == Calibrated::Last {
        shard.calibrate().await;
        shard.flush().await;
    }
    shard
}

const EVERY_ORDER: [Calibrated; 4] = [
    Calibrated::Never,
    Calibrated::FirstAndFlushed,
    Calibrated::First,
    Calibrated::Last,
];

#[tokio::test]
async fn a_shard_of_documents_alone_is_the_same_after_a_restart() {
    for calibrated in EVERY_ORDER {
        let directory = directory("restart");
        let mut shard = documents_alone(&directory, calibrated).await;
        let running = shard.says().await;
        // A sealed document takes its place in the vector index of a
        // calibrated shard, and the places of both legs agree.
        let places = if calibrated == Calibrated::Never {
            0
        } else {
            2
        };
        assert_eq!(running.vectors, places, "{calibrated:?}");
        assert_eq!(running.exact, (places > 0, places), "{calibrated:?}");
        shard.assert_refuses_vectors("running").await;

        for restart in ["reopened", "reopened again"] {
            let reopened = Shard::open(&directory).await;
            let mut shard =
                reopened.unwrap_or_else(|error| panic!("{calibrated:?}, {restart}: {error}"));
            assert_eq!(shard.says().await, running, "{calibrated:?}, {restart}");
            shard.assert_refuses_vectors(restart).await;
            shard.flush().await;
        }
    }
}

#[tokio::test]
async fn a_calibration_after_the_documents_counts_their_places_at_once() {
    let directory = directory("late-calibration");
    let mut shard = documents_alone(&directory, Calibrated::Never).await;
    shard.calibrate().await;
    let calibrated = shard.says().await;
    assert_eq!((calibrated.vectors, calibrated.exact), (2, (true, 2)));
    shard.flush().await;
    assert_eq!(shard.says().await, calibrated);
}

#[tokio::test]
async fn a_compaction_of_documents_alone_keeps_the_calibration() {
    let directory = directory("compaction");
    let mut shard = documents_alone(&directory, Calibrated::First).await;
    let before = shard.says().await;
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    };
    shard.client.delete_documents(delete).await.unwrap();
    let compact = CompactShardRequest::default();
    shard.client.compact_shard(compact).await.unwrap();

    let compacted = shard.says().await;
    let expected = Says {
        vectors: 1,
        exact: (true, 1),
        documents: 1,
        live: 1,
        ..before
    };
    assert_eq!(compacted, expected);
    shard.add_documents(1).await;
    shard.flush().await;
    let grown = shard.says().await;
    assert_eq!((grown.vectors, grown.exact), (2, (true, 2)));
    let mut reopened = Shard::open(&directory).await.unwrap();
    assert_eq!(reopened.says().await, grown);
}

/// With retained prefixes too: only a row with a vector has any to retain.
#[tokio::test]
async fn a_snapshot_of_documents_alone_installs() {
    for prefixes in [&[][..], &[4][..]] {
        let directory = directory("snapshot");
        let retaining = |shard: &str| NodeConfig {
            matryoshka_prefix_dims: prefixes.to_vec(),
            ..config(&directory.join(shard))
        };
        let mut source = Shard::serve(retaining("source")).await.unwrap();
        source.calibrate().await;
        source.add_documents(2).await;
        source.flush().await;
        let install = InstallSnapshotFromRequest {
            source: Some(Source::PeerAddr(source.addr.clone())),
            ..Default::default()
        };
        let mut receiver = Shard::serve(retaining("receiver")).await.unwrap();
        let installed = receiver.client.install_snapshot_from(install).await;
        installed.unwrap_or_else(|refusal| panic!("{prefixes:?}: {refusal}"));

        assert_eq!(receiver.says().await, source.says().await, "{prefixes:?}");
        receiver.assert_refuses_vectors("installed").await;
        let mut reopened = Shard::serve(retaining("receiver")).await.unwrap();
        assert_eq!(reopened.says().await, source.says().await, "{prefixes:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_children_of_documents_alone_keep_the_calibration() {
    let directory = directory("split");
    let mut source = documents_alone(&directory, Calibrated::First).await;
    let parent = source.says().await;
    let log = pipestream_search::wal::wal_dir(&directory.join("shard"));
    let (gens, out) = ([resolve_gen(&log).unwrap()], directory.join("children"));
    let runtime = tokio::runtime::Handle::current();
    let split = split_logs_with(&SplitRequest::new(&gens, 2, &out), &mut |documents| {
        let analyzed = analyze_batch_streams(NATIVE_ANALYSIS_BACKEND, documents, 1);
        tokio::task::block_in_place(|| runtime.block_on(analyzed)).map_err(|e| e.to_string())
    });

    let mut documents = 0;
    for image in split.unwrap().children {
        let mut child = Shard::serve(config(&image.vector_path)).await.unwrap();
        let says = child.says().await;
        let rows = says.documents;
        documents += rows;
        let expected = Says {
            vectors: rows,
            exact: (true, rows),
            documents: rows,
            live: rows,
            ..parent.clone()
        };
        assert_eq!(says, expected);
    }
    assert_eq!(documents, parent.documents);
}
