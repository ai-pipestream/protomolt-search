//! `record-embedding` on shards built before shards recorded the embedding
//! their vectors came from: the operator names it, with the node stopped,
//! on every copy.

#[path = "common/dir.rs"]
mod dir;

use std::path::{Path, PathBuf};

use dir::tempdir;
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{self, embedding, fit_calibration, unit_vectors};
use pipestream_search::node::{segments_root, NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, FlushRequest, HealthRequest, VectorBitmapRequest,
};
use pipestream_search::segments::{
    record_embedding_offline, write_manifest_file, RecordedEmbedding, SegmentCatalog,
};
use tonic::transport::Channel;

const DIM: usize = 16;

fn config(path: &Path, model: &str) -> NodeConfig {
    NodeConfig {
        index_path: Some(path.to_path_buf()),
        wal: true,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        vector_embedding: Some(embedding(model, DIM)),
        ..Default::default()
    }
}

async fn client(addr: &str) -> NodeServiceClient<Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

async fn stop<T>(server: tokio::task::JoinHandle<T>) {
    server.abort();
    let _ = server.await;
}

/// A sealed shard of four rows made under `model`, stopped, with the record
/// taken out of its catalog and its log: a shard as built before shards
/// recorded the embedding.
async fn old_shard(path: &Path, model: &str) {
    let (addr, server) = harness::start_empty_node(config(path, model)).await;
    let mut c = client(&addr).await;
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(256, DIM, 0xCA1));
    c.configure_vector_backend(harness::embedded_backend_request(DIM, 4, &shift, &scale))
        .await
        .unwrap();
    let docs = (0..4).map(|i| AddDocumentsRequest {
        text: format!("row {i} of the shard"),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    c.add_documents(tokio_stream::iter(docs)).await.unwrap();
    let batch = AddVectorsRequest {
        vectors: unit_vectors(4, DIM, 1),
        dim: DIM as u32,
        embedding_model: model.into(),
        ..Default::default()
    };
    harness::add_vectors(&c, tokio_stream::iter([batch]))
        .await
        .unwrap();
    c.flush(FlushRequest {}).await.unwrap();
    stop(server).await;
    let root = segments_root(path);
    let mut manifest = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    manifest.embedding = None;
    write_manifest_file(&SegmentCatalog::manifest_path(&root), &manifest).unwrap();
    let wal = pipestream_search::wal::wal_dir(path);
    let (_, generation) = pipestream_search::wal::latest_gen(&wal).unwrap().unwrap();
    let mut log = pipestream_search::wal::read_manifest(&generation).unwrap();
    log.vector_embedding.clear();
    pipestream_search::wal::write_manifest(&generation, &log).unwrap();
}

fn shard(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}.tv"))
}

fn open_error(path: &Path, model: &str) -> String {
    match NodeServiceImpl::open(config(path, model), None) {
        Ok(_) => panic!("the open under {model} succeeded"),
        Err(error) => error,
    }
}

async fn vector_count(addr: &str) -> u64 {
    let mut c = client(addr).await;
    c.health(HealthRequest {})
        .await
        .unwrap()
        .into_inner()
        .num_vectors
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_shard_opens_once_its_model_is_recorded() {
    let dir = tempdir("old-shard");
    let path = shard(&dir, "one");
    old_shard(&path, "model-a").await;
    let error = open_error(&path, "model-a");
    assert!(
        error.contains("records no embedding") && error.contains("record-embedding"),
        "{error}"
    );
    assert_eq!(
        record_embedding_offline(&path, &embedding("model-a", DIM)),
        Ok(RecordedEmbedding::Recorded)
    );
    assert_eq!(
        record_embedding_offline(&path, &embedding("model-a", DIM)),
        Ok(RecordedEmbedding::AlreadyRecorded)
    );
    let error = open_error(&path, "model-b");
    assert!(
        error.contains("model-a") && error.contains("model-b"),
        "{error}"
    );
    let (addr, server) = harness::start_opened_node(config(&path, "model-a")).await;
    assert_eq!(vector_count(&addr).await, 4);
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_holding_a_shard_file_is_refused() {
    let dir = tempdir("held");
    let path = shard(&dir, "one");
    old_shard(&path, "model-a").await;
    let held = SegmentCatalog::manifest_path(&segments_root(&path));
    let mut holder = std::process::Command::new("sleep")
        .arg("60")
        .stdin(std::fs::File::open(&held).unwrap())
        .spawn()
        .unwrap();
    let refused = record_embedding_offline(&path, &embedding("model-a", DIM));
    holder.kill().unwrap();
    holder.wait().unwrap();
    let error = refused.unwrap_err();
    assert!(
        error.contains(&format!("process {} (sleep)", holder.id())),
        "{error}"
    );
    let manifest = SegmentCatalog::read_manifest(&segments_root(&path))
        .unwrap()
        .unwrap();
    assert!(manifest.embedding.is_none());
    assert_eq!(
        record_embedding_offline(&path, &embedding("model-a", DIM)),
        Ok(RecordedEmbedding::Recorded)
    );
}

/// Each copy takes the command on its own. Copies recorded under different
/// names never serve one model together: a node of the other model refuses
/// to open the copy, and a search naming the other model is refused by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copies_recorded_under_different_models_do_not_serve_together() {
    let dir = tempdir("copies");
    let (first, second) = (shard(&dir, "first"), shard(&dir, "second"));
    old_shard(&first, "model-a").await;
    old_shard(&second, "model-a").await;
    record_embedding_offline(&first, &embedding("model-a", DIM)).unwrap();
    record_embedding_offline(&second, &embedding("model-b", DIM)).unwrap();
    let error = open_error(&second, "model-a");
    assert!(
        error.contains("model-a") && error.contains("model-b"),
        "{error}"
    );
    let (addr, server) = harness::start_opened_node(config(&second, "model-b")).await;
    let refused = client(&addr)
        .await
        .resolve_vector_bitmap(VectorBitmapRequest {
            field: "vector".into(),
            embedding_model: "model-a".into(),
            visibility: None,
        })
        .await
        .expect_err("a search naming model-a on the model-b copy");
    assert!(
        refused.message().contains("model-a"),
        "{}",
        refused.message()
    );
    stop(server).await;
    let (addr, server) = harness::start_opened_node(config(&first, "model-a")).await;
    assert_eq!(vector_count(&addr).await, 4);
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_naming_another_model_is_refused() {
    let dir = tempdir("log-names");
    let path = shard(&dir, "one");
    old_shard(&path, "model-a").await;
    let wal = pipestream_search::wal::wal_dir(&path);
    let (_, generation) = pipestream_search::wal::latest_gen(&wal).unwrap().unwrap();
    let mut log = pipestream_search::wal::read_manifest(&generation).unwrap();
    log.vector_embedding = prost::Message::encode_to_vec(&embedding("model-a", DIM));
    pipestream_search::wal::write_manifest(&generation, &log).unwrap();
    let error = record_embedding_offline(&path, &embedding("model-b", DIM)).unwrap_err();
    assert!(
        error.contains("log") && error.contains("model-a") && error.contains("model-b"),
        "{error}"
    );
    assert_eq!(
        record_embedding_offline(&path, &embedding("model-a", DIM)),
        Ok(RecordedEmbedding::Recorded)
    );
}
