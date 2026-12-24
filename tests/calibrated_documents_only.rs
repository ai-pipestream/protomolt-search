//! A shard has a vector calibration, and its rows so far are documents
//! without a vector. A restart keeps the shard and the calibration.

use std::path::Path;

use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, serve_node, test_embedding, unit_vectors,
};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{AddDocumentsRequest, FlushRequest, HealthRequest};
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

async fn serve(directory: &Path) -> Result<Client, String> {
    let config = NodeConfig {
        index_path: Some(directory.join("shard")),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        vector_embedding: test_embedding(DIM),
        wal: true,
        ..Default::default()
    };
    let node = NodeServiceImpl::open(config, None)?;
    let (addr, _server) = serve_node(node).await;
    NodeServiceClient::connect(addr)
        .await
        .map_err(|error| error.to_string())
}

async fn calibrated(directory: &Path) -> Client {
    let mut shard = serve(directory).await.unwrap();
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    shard.configure_vector_backend(backend).await.unwrap();
    shard
}

async fn add_document_and_flush(shard: &mut Client) {
    let document = AddDocumentsRequest {
        text: "a document".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let documents = tokio_stream::iter([document]);
    shard.add_documents(documents).await.unwrap();
    shard.flush(FlushRequest {}).await.unwrap();
}

#[tokio::test]
async fn a_shard_flushed_before_its_first_document_opens_again() {
    let directory = directory("early-flush");
    let mut shard = calibrated(&directory).await;
    shard.flush(FlushRequest {}).await.unwrap();
    add_document_and_flush(&mut shard).await;
    let reopened = serve(&directory).await;
    assert!(reopened.is_ok(), "{:?}", reopened.err());
}

#[tokio::test]
async fn a_shard_with_documents_alone_keeps_its_calibration() {
    let directory = directory("calibration");
    let mut shard = calibrated(&directory).await;
    add_document_and_flush(&mut shard).await;
    let before = shard.health(HealthRequest {}).await.unwrap().into_inner();
    let mut shard = serve(&directory).await.unwrap();
    let after = shard.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!(
        (after.dim, after.scoring_fingerprint),
        (before.dim, before.scoring_fingerprint)
    );
}
