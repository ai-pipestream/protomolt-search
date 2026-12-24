//! A shard seals rows that leave a text field unused, and then takes a row
//! that uses it: the field's analysis is new to the shard, not another one.

use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, serve_node, test_embedding, unit_vectors,
};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, DocumentField, FlushRequest, HealthRequest,
};
use tonic::transport::Channel;

#[path = "common/scratch.rs"]
mod scratch;

const DIM: usize = 8;

type Client = NodeServiceClient<Channel>;

/// The shard at `path`, opened and served, with the text fields `fields`.
async fn serve(path: &std::path::Path, fields: &[&str]) -> Client {
    let config = NodeConfig {
        index_path: Some(path.join("shard")),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        bm25_fields: fields.iter().map(|field| field.to_string()).collect(),
        vector_embedding: test_embedding(DIM),
        wal: true,
        ..Default::default()
    };
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, _server) = serve_node(node).await;
    NodeServiceClient::connect(addr).await.unwrap()
}

async fn add_document(shard: &mut Client, title: Option<&str>) {
    let fields = title.map(|text| DocumentField {
        field: "title".into(),
        text: text.into(),
        analysis: Some(body_spec()),
    });
    let document = AddDocumentsRequest {
        text: "a document".into(),
        analysis: Some(body_spec()),
        fields: fields.into_iter().collect(),
        ..Default::default()
    };
    shard
        .add_documents(tokio_stream::iter([document]))
        .await
        .unwrap();
}

async fn add_vector(shard: &mut Client) {
    let vector = AddVectorsRequest {
        vectors: unit_vectors(1, DIM, 11),
        dim: DIM as u32,
        ..Default::default()
    };
    shard
        .add_vectors(tokio_stream::iter([vector]))
        .await
        .unwrap();
}

/// Flush the shard, and check that it still holds its two rows once reopened,
/// `vectors` of them with a vector.
async fn flush_and_reopen(
    mut shard: Client,
    path: &std::path::Path,
    fields: &[&str],
    vectors: u64,
) {
    let flushed = shard.flush(FlushRequest {}).await;
    flushed.expect("the shard seals the row that uses the field first");
    let mut reopened = serve(path, fields).await;
    let health = reopened.health(HealthRequest {}).await.unwrap();
    let health = health.into_inner();
    assert_eq!((health.document_slots, health.num_vectors), (2, vectors));
}

#[tokio::test]
async fn a_shard_that_sealed_only_vectors_takes_its_first_document() {
    let path = scratch::scratch_path(&format!("late-body-{}", std::process::id()));
    std::fs::create_dir_all(&path).unwrap();
    let mut shard = serve(&path, &["body"]).await;
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    shard.configure_vector_backend(backend).await.unwrap();
    add_vector(&mut shard).await;
    shard.flush(FlushRequest {}).await.unwrap();

    add_document(&mut shard, None).await;
    add_vector(&mut shard).await;
    flush_and_reopen(shard, &path, &["body"], 2).await;
}

#[tokio::test]
async fn a_shard_whose_documents_had_no_title_takes_the_first_one() {
    let path = scratch::scratch_path(&format!("late-title-{}", std::process::id()));
    std::fs::create_dir_all(&path).unwrap();
    let fields = ["body", "title"];
    let mut shard = serve(&path, &fields).await;
    add_document(&mut shard, None).await;
    shard.flush(FlushRequest {}).await.unwrap();

    add_document(&mut shard, Some("a title")).await;
    flush_and_reopen(shard, &path, &fields, 0).await;
}
