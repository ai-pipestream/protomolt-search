//! A shard whose rows so far are documents without a vector says the same of
//! itself before and after a restart: it keeps the vector calibration it
//! got, and it refuses vectors for the documents it has sealed.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use pipestream_search::analyzer::{analyze_batch_streams, body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, serve_node, test_embedding, unit_vectors,
};
use pipestream_search::hnsw::{HnswConfig, HNSW};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::install_snapshot_from_request::Source;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, CompactShardRequest, ConfigureVectorBackendRequest,
    DeleteDocumentsRequest, FlushRequest, HealthRequest, InstallSnapshotFromRequest,
    VectorBackendConfig,
};
use pipestream_search::reshard::{resolve_gen, split_logs_with, SplitRequest};
use pipestream_search::vector::EMBEDDED_TURBOVEC;
use pipestream_search::wal;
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

fn calibration() -> ConfigureVectorBackendRequest {
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    embedded_backend_request(DIM, 4, &shift, &scale)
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
        self.try_calibrate().await.unwrap();
    }

    async fn try_calibrate(&mut self) -> Result<(), tonic::Status> {
        let configured = self.client.configure_vector_backend(calibration());
        configured.await.map(|_| ())
    }

    async fn compact_without_the_first_row(&mut self) {
        let delete = DeleteDocumentsRequest {
            doc_ids: vec![0],
            ..Default::default()
        };
        self.client.delete_documents(delete).await.unwrap();
        let compact = CompactShardRequest::default();
        self.client.compact_shard(compact).await.unwrap();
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

    /// Documents, and then a vector for each.
    async fn add_rows(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        self.add_documents(count).await;
        let vectors = AddVectorsRequest::vectors_only(
            unit_vectors(count, DIM, 3),
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        );
        let vectors = tokio_stream::iter([vectors]);
        pipestream_search::harness::add_vectors(&self.client, vectors)
            .await
            .unwrap();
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
        let vector = AddVectorsRequest::vectors_only(
            unit_vectors(1, DIM, 3),
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        );
        let vector = tokio_stream::iter([vector]);
        let refused = pipestream_search::harness::add_vectors(&self.client, vector)
            .await
            .expect_err(when);
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{when}");
        let refused = refused.message();
        assert!(
            refused.contains("sealed in segments without vectors, so this shard takes no vector"),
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
    LastAndFlushed,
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
    if matches!(calibrated, Calibrated::Last | Calibrated::LastAndFlushed) {
        shard.calibrate().await;
    }
    if calibrated == Calibrated::LastAndFlushed {
        shard.flush().await;
    }
    shard
}

const EVERY_ORDER: [Calibrated; 5] = [
    Calibrated::Never,
    Calibrated::FirstAndFlushed,
    Calibrated::First,
    Calibrated::Last,
    Calibrated::LastAndFlushed,
];

const EITHER_SIDE: [Calibrated; 3] = [
    Calibrated::First,
    Calibrated::Last,
    Calibrated::LastAndFlushed,
];

/// The generation of the log of the shard in `directory`.
fn generation(directory: &Path) -> PathBuf {
    resolve_gen(&wal::wal_dir(&directory.join("shard"))).unwrap()
}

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
    for calibrated in EITHER_SIDE {
        let directory = directory("compaction");
        let mut shard = documents_alone(&directory, calibrated).await;
        let before = shard.says().await;
        shard.compact_without_the_first_row().await;

        let compacted = shard.says().await;
        let expected = Says {
            vectors: 1,
            exact: (true, 1),
            documents: 1,
            live: 1,
            ..before
        };
        assert_eq!(compacted, expected, "{calibrated:?}");
        shard.add_documents(1).await;
        shard.flush().await;
        let grown = shard.says().await;
        assert_eq!((grown.vectors, grown.exact), (2, (true, 2)));
        let mut reopened = Shard::open(&directory).await.unwrap();
        assert_eq!(reopened.says().await, grown, "{calibrated:?}");
    }
}

/// The first vector sets up the vectors of a shard whose provider needs no
/// calibration, and it comes after its document. A compaction builds from
/// the log, so the log has to say how they are stored.
#[tokio::test]
async fn a_shard_whose_first_vector_follows_its_document_compacts() {
    let directory = directory("first-vector");
    let config = NodeConfig {
        vector_backend: HNSW.to_string(),
        ..config(&directory.join("shard"))
    };
    let mut shard = Shard::serve(config).await.unwrap();
    shard.add_documents(2).await;
    let vectors = AddVectorsRequest::vectors_only(
        unit_vectors(2, DIM, 3),
        DIM as u32,
        pipestream_search::harness::TEST_MODEL,
    );
    let vectors = tokio_stream::iter([vectors]);
    pipestream_search::harness::add_vectors(&shard.client, vectors)
        .await
        .unwrap();
    shard.flush().await;
    let before = shard.says().await;
    shard.compact_without_the_first_row().await;
    let expected = Says {
        vectors: 1,
        exact: (true, 1),
        documents: 1,
        live: 1,
        ..before
    };
    assert_eq!(shard.says().await, expected);
}

/// An earlier build left the calibration out of a log that held documents.
#[tokio::test]
async fn a_start_completes_the_log_of_an_earlier_build() {
    let directory = directory("earlier-build");
    let mut shard = documents_alone(&directory, Calibrated::LastAndFlushed).await;
    let before = shard.says().await;
    let generation = generation(&directory);
    let mut manifest = wal::read_manifest(&generation).unwrap();
    manifest.dim = 0;
    manifest.vector_config_format = String::new();
    manifest.vector_config_payload = Vec::new();
    wal::write_manifest(&generation, &manifest).unwrap();

    let mut shard = Shard::open(&directory).await.unwrap();
    assert_eq!(shard.says().await, before);
    shard.compact_without_the_first_row().await;
    assert_eq!(shard.says().await.fingerprint, before.fingerprint);
}

/// The two files that hold a calibration: the manifest of the log and,
/// written after it, the vector index without a row.
#[tokio::test]
async fn a_calibration_that_is_not_on_disk_is_refused() {
    for sealed in [0, 2] {
        let directory = directory("no-disk");
        let mut shard = Shard::open(&directory).await.unwrap();
        if sealed > 0 {
            shard.add_documents(sealed).await;
            shard.flush().await;
        }
        let before = shard.says().await;
        for file in [
            wal::manifest_path(&generation(&directory)),
            directory.join("shard"),
        ] {
            let away = directory.join("away");
            let held = file.exists();
            if held {
                std::fs::rename(&file, &away).unwrap();
            }
            // No file can take the place of a directory.
            std::fs::create_dir(&file).unwrap();
            let refused = shard.try_calibrate().await.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Internal, "{refused}");
            let name = file.file_name().unwrap().to_str().unwrap();
            assert!(refused.message().contains(name), "{refused}");
            assert_eq!(shard.says().await, before, "{name}, {sealed} documents");
            std::fs::remove_dir(&file).unwrap();
            if held {
                std::fs::rename(&away, &file).unwrap();
            }
        }
        shard.calibrate().await;
        let calibrated = shard.says().await;
        assert_eq!(calibrated.dim as usize, DIM);
        let mut reopened = Shard::open(&directory).await.unwrap();
        assert_eq!(reopened.says().await, calibrated, "{sealed} documents");
    }
}

/// The file grows with the dimension, and a shard of documents alone
/// flushes as often as any other.
#[tokio::test]
async fn a_flush_leaves_the_calibration_on_disk_as_it_is() {
    let hnsw = HnswConfig::default().backend_config().unwrap();
    let hnsw = ConfigureVectorBackendRequest {
        dim: DIM as u32,
        config: Some(VectorBackendConfig {
            backend_kind: hnsw.backend_kind,
            config_format: hnsw.config_format,
            payload: hnsw.payload,
        }),
    };
    for (name, configuration) in [(HNSW, hnsw), (EMBEDDED_TURBOVEC, calibration())] {
        let directory = directory("rewrite");
        let mut settings = config(&directory.join("shard"));
        settings.vector_backend = name.to_string();
        let mut shard = Shard::serve(settings).await.unwrap();
        let configured = shard.client.configure_vector_backend(configuration).await;
        configured.unwrap();
        shard.add_documents(1).await;
        shard.flush().await;
        let image = directory.join("shard");
        let long_ago = SystemTime::UNIX_EPOCH;
        let file = std::fs::File::options().write(true).open(&image).unwrap();
        file.set_modified(long_ago).unwrap();
        for _ in 0..2 {
            shard.add_documents(1).await;
            shard.flush().await;
            let modified = image.metadata().unwrap().modified().unwrap();
            assert_eq!(modified, long_ago, "{name}");
        }
        std::fs::remove_file(&image).unwrap();
        shard.flush().await;
        assert!(image.exists(), "{name}: a lost file is written again");
    }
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

/// What the two children of a split of the shard in `directory` say.
async fn children(directory: &Path) -> Vec<Says> {
    let runtime = tokio::runtime::Handle::current();
    let (gens, out) = ([generation(directory)], directory.join("children"));
    let split = split_logs_with(&SplitRequest::new(&gens, 2, &out), &mut |documents| {
        let analyzed = analyze_batch_streams(NATIVE_ANALYSIS_BACKEND, documents, 1);
        tokio::task::block_in_place(|| runtime.block_on(analyzed)).map_err(|e| e.to_string())
    });
    let mut children = Vec::new();
    for image in split.unwrap().children {
        let mut child = Shard::serve(config(&image.vector_path)).await.unwrap();
        children.push(child.says().await);
    }
    children
}

/// A live split holds each child to the fingerprint of its source, so it
/// would never finish for a source that came back without its calibration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_stopped_before_its_first_flush_splits_into_its_like() {
    for rows_before in [0, 2] {
        let directory = directory("stopped-early");
        let mut shard = Shard::open(&directory).await.unwrap();
        shard.calibrate().await;
        let calibrated = shard.says().await.fingerprint;
        shard.add_rows(rows_before).await;

        let mut shard = Shard::open(&directory).await.unwrap();
        shard.add_rows(8).await;
        shard.flush().await;
        assert_eq!(shard.says().await.fingerprint, calibrated, "{rows_before}");
        let children = children(&directory).await;
        assert_eq!(children.iter().map(|says| says.vectors).sum::<u64>(), 8);
        for says in children {
            assert_eq!(says.fingerprint, calibrated, "{rows_before}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_children_of_documents_alone_keep_the_calibration() {
    for calibrated in EITHER_SIDE {
        let directory = directory("split");
        let mut source = documents_alone(&directory, calibrated).await;
        let parent = source.says().await;
        let mut documents = 0;
        for says in children(&directory).await {
            let rows = says.documents;
            documents += rows;
            let expected = Says {
                vectors: rows,
                exact: (true, rows),
                documents: rows,
                live: rows,
                ..parent.clone()
            };
            assert_eq!(says, expected, "{calibrated:?}");
        }
        assert_eq!(documents, parent.documents, "{calibrated:?}");
    }
}
