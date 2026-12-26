//! Served shards and keyed rows for the tests of the live tail.

use std::path::PathBuf;

use tonic::transport::Channel;

use super::{client, keyed_request, LiveChild, LiveReshardState};
use crate::coordinator::stable_routing_hash;
use crate::harness::{
    embedded_backend_request, serve_node, test_embedding, unit_vectors, TEST_MODEL,
};
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{AddDocumentsRequest, AddVectorsRequest, ExactVectorRescoreRequest};

/// A served shard with a vector backend and no rows, removed on drop.
pub(super) struct Shard {
    dir: PathBuf,
    pub(super) index_path: PathBuf,
    pub(super) addr: String,
    pub(super) client: NodeServiceClient<Channel>,
}

impl Drop for Shard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

const DIM: usize = 8;

impl Shard {
    pub(super) async fn start(name: &str) -> Self {
        Self::calibrated(name, 1.0).await
    }

    /// A shard with its own `scale` of the vector coordinates. Shards of
    /// different scales score differently.
    pub(super) async fn calibrated(name: &str, scale: f32) -> Self {
        let dir = std::env::temp_dir().join(format!("live-tail-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let index_path = dir.join("shard.tv");
        let (addr, mut client) = Self::serve(index_path.clone()).await;
        let backend = embedded_backend_request(DIM, 4, &[0.0; DIM], &[scale; DIM]);
        client.configure_vector_backend(backend).await.unwrap();
        Self {
            dir,
            index_path,
            addr,
            client,
        }
    }

    async fn serve(index_path: PathBuf) -> (String, NodeServiceClient<Channel>) {
        let config = NodeConfig {
            index_path: Some(index_path),
            analysis_addr: Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.to_string()),
            vector_embedding: test_embedding(DIM),
            wal: true,
            ..Default::default()
        };
        let node = NodeServiceImpl::open(config, None).unwrap();
        let (addr, _server) = serve_node(node).await;
        let client = client(&addr).unwrap();
        (addr, client)
    }

    /// Serve the shard from its files again, at a new address.
    pub(super) async fn reopen(&mut self) {
        (self.addr, self.client) = Self::serve(self.index_path.clone()).await;
    }

    /// The identity of the shard's live log.
    pub(super) async fn log_id(&mut self) -> String {
        let health = self.client.health(crate::pb::HealthRequest {});
        health.await.unwrap().into_inner().wal_log_id
    }

    pub(super) async fn add_document(&mut self, row: u64, text: String) {
        let request = keyed_request(document(text), &key(row)).unwrap();
        self.client.add_documents(request).await.unwrap();
    }

    pub(super) async fn add_vector(&mut self, row: u64) {
        let request = keyed_request(vector(row), &key(row)).unwrap();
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
