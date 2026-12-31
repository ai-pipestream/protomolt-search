//! Served shards and keyed rows for the tests of the live tail, and of a
//! shard that stops and starts.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::http2::Channel;

use super::{client, health_of, keyed_request, LiveChild, LiveReshardState};
use crate::coordinator::stable_routing_hash;
use crate::harness::{
    embedded_backend_request, serve_node, test_embedding, unit_vectors, TEST_MODEL,
};
use crate::node::{write_shard, NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    AddDocumentsRequest, AddVectorsRequest, ExactVectorRescoreRequest, ExportSnapshotRequest,
    HealthResponse, RowRef, SnapshotRepositoryManifest,
};

/// A served shard without rows, removed on drop.
pub(super) struct Shard {
    dir: PathBuf,
    pub(super) index_path: PathBuf,
    pub(super) addr: String,
    pub(super) client: NodeServiceClient<Channel>,
    pub(super) node: NodeServiceImpl,
    /// The rows of the documents that wait for their vectors, as the shard named them.
    pub(super) waiting: BTreeMap<u64, RowRef>,
    server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Drop for Shard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

const DIM: usize = 8;

fn config(index_path: &Path) -> NodeConfig {
    NodeConfig {
        index_path: Some(index_path.to_path_buf()),
        analysis_addr: Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.to_string()),
        vector_embedding: test_embedding(DIM),
        wal: true,
        ..Default::default()
    }
}

/// What the process of `node` does last in an orderly stop, and how many
/// rows no segment holds then.
pub(super) async fn rows_kept_by_a_stop(node: &NodeServiceImpl) -> u64 {
    let last = node.flush_before_exit().await;
    last.flushed.unwrap();
    last.kept.unwrap();
    last.unsealed
}

pub(super) async fn health(shard: &Shard) -> HealthResponse {
    health_of(&shard.addr, "shard", Default::default())
        .await
        .unwrap()
}

impl Shard {
    pub(super) async fn start(name: &str) -> Self {
        Self::calibrated(name, 1.0).await
    }

    /// A shard with its own `scale` of the vector coordinates. Shards of
    /// different scales score differently.
    pub(super) async fn calibrated(name: &str, scale: f32) -> Self {
        let mut shard = Self::without_vectors(name).await;
        let backend = embedded_backend_request(DIM, 4, &[0.0; DIM], &[scale; DIM]);
        let configured = shard.client.configure_vector_backend(backend).await;
        configured.unwrap();
        shard
    }

    /// A shard without a calibration, for documents alone.
    pub(super) async fn without_vectors(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("live-tail-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let index_path = dir.join("shard.tv");
        let node = NodeServiceImpl::open(config(&index_path), None).unwrap();
        let (addr, server) = serve_node(node.clone()).await;
        Self {
            dir,
            index_path,
            client: client(&addr, Default::default()).unwrap(),
            addr,
            node,
            waiting: BTreeMap::new(),
            server,
        }
    }

    /// End the shard's process in order. Returns how many rows no segment
    /// holds then.
    pub(super) async fn stop(&mut self) -> u64 {
        self.server.abort();
        rows_kept_by_a_stop(&self.node).await
    }

    /// End it in a crash that kept every record of the log.
    pub(super) fn crash(&mut self) {
        self.server.abort();
        let mut guard = write_shard(&self.node.state);
        guard.wal.as_mut().expect("a logged shard").flush().unwrap();
    }

    /// Start it again over its files, with `change` in its configuration.
    pub(super) async fn start_again(&mut self, change: impl FnOnce(&mut NodeConfig)) {
        let mut config = config(&self.index_path);
        change(&mut config);
        self.node = NodeServiceImpl::open(config, None).unwrap();
        (self.addr, self.server) = serve_node(self.node.clone()).await;
        self.client = client(&self.addr, Default::default()).unwrap();
    }

    /// Export a snapshot into the directory `name` beside the shard.
    pub(super) async fn export(&mut self, name: &str) -> (PathBuf, SnapshotRepositoryManifest) {
        let repository = self.dir.join(name);
        let request = ExportSnapshotRequest {
            directory: repository.display().to_string(),
        };
        let exported = self.client.export_snapshot(request).await.unwrap();
        (repository, exported.into_inner().manifest.unwrap())
    }

    /// Stop the shard in order and serve it from its files again, at a new
    /// address.
    pub(super) async fn reopen(&mut self) {
        self.stop().await;
        self.start_again(|_| {}).await;
    }

    /// The identity of the shard's live log.
    pub(super) async fn log_id(&mut self) -> String {
        let health = self.client.health(crate::pb::HealthRequest {});
        health.await.unwrap().into_inner().wal_log_id
    }

    pub(super) async fn add_document(&mut self, row: u64, text: String) {
        let request = keyed_request(document(text), &key(row)).unwrap();
        let added = self.client.add_documents(request).await.unwrap();
        let named = added.into_inner().first_row.map(|name| (row, name));
        self.waiting.extend(named);
    }

    pub(super) async fn add_vector(&mut self, row: u64) {
        let vector = vector(row).beside(self.waiting.get(&row).cloned());
        let request = keyed_request(vector, &key(row)).unwrap();
        self.client.add_vectors(request).await.unwrap();
    }

    /// The slot that holds exactly the vector of `row`.
    pub(super) async fn slot_of_vector(&mut self, row: u64) -> Option<u64> {
        let request = ExactVectorRescoreRequest {
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            vector: vector(row).vectors,
            candidate_ids: (0..64).collect(),
            ..Default::default()
        };
        let scored = self.client.exact_vector_rescore(request).await.unwrap();
        let hits = scored.into_inner().hits;
        let same = hits.iter().find(|hit| hit.score > 0.999);
        same.map(|hit| hit.doc_id)
    }
}

pub(super) fn key(row: u64) -> Vec<u8> {
    format!("row-{row}").into_bytes()
}

pub(super) fn document(text: String) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text,
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    }
}

pub(super) fn vector(row: u64) -> AddVectorsRequest {
    AddVectorsRequest::vectors_only(unit_vectors(1, DIM, row + 1), DIM as u32, TEST_MODEL)
}

/// Two rows that route to the first and the second of two children.
pub(super) fn a_row_for_each_child() -> [u64; 2] {
    let first = |row: &u64| stable_routing_hash(&key(*row)) < u64::MAX / 2;
    [
        (0..).find(first).unwrap(),
        (0..).find(|row| !first(row)).unwrap(),
    ]
}

/// A reshard of the empty shard at `source` into the empty shards at
/// `children`, which take equal parts of the hash space.
pub(super) fn empty_reshard(source: &str, children: &[&str]) -> LiveReshardState {
    let parts = children.len() as u64;
    let start = |part: u64| part * (u64::MAX / parts);
    let children = (0..parts)
        .zip(children)
        .map(|(part, addr)| LiveChild {
            addr: addr.to_string(),
            replica: None,
            hash_lo: start(part),
            hash_hi: match part + 1 == parts {
                true => u64::MAX,
                false => start(part + 1) - 1,
            },
            slot_offset: 0,
            base_vectors: 0,
            base_document_slots: 0,
            applied_vectors: 0,
            applied_documents: 0,
        })
        .collect();
    LiveReshardState {
        source: source.to_string(),
        source_hash_lo: 0,
        source_hash_hi: u64::MAX,
        source_slot_offset: Some(0),
        source_wal_generation: 0,
        source_clock: 0,
        source_log_id: "source-log".to_string(),
        old_topology_generation: 1,
        new_topology_generation: 2,
        children,
    }
}
