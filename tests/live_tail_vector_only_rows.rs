//! The live tail of a reshard across rows that have a vector and no
//! document. A flush gives such a row an empty document slot, which is not a
//! document the tail has sent.

use pipestream_search::analyzer::{analyze_batch_streams, body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, serve_node, test_embedding, unit_vectors,
};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, FlushRequest, GetDocumentsRequest,
};
use pipestream_search::replication::{
    catch_up_children_once, encode_stable_keys, initialize_live_reshard, LiveChild,
    LiveReshardState, LiveSource, STABLE_KEYS_METADATA,
};
use pipestream_search::reshard::{resolve_gen, split_stable_logs_with, SplitRequest};
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::Request;

#[path = "common/scratch.rs"]
mod scratch;

const DIM: usize = 8;

type Client = NodeServiceClient<Channel>;

/// The shard at `index_path`, opened and served: its address and a client.
async fn serve(index_path: std::path::PathBuf, slot_offset: u64) -> (String, Client) {
    let config = NodeConfig {
        index_path: Some(index_path),
        slot_offset,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        vector_embedding: test_embedding(DIM),
        wal: true,
        ..Default::default()
    };
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, _server) = serve_node(node).await;
    let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    (addr, client)
}

/// An empty source shard with its vector backend configured.
async fn empty_source(index_path: std::path::PathBuf) -> (String, Client) {
    let (addr, mut source) = serve(index_path, 0).await;
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    source.configure_vector_backend(backend).await.unwrap();
    (addr, source)
}

/// `message` as the one row `row` of an ingest stream, under its stable key.
fn keyed<T>(row: usize, message: T) -> Request<tokio_stream::Iter<std::array::IntoIter<T, 1>>> {
    let keys = encode_stable_keys(&[format!("row-{row}").into_bytes()]).unwrap();
    let mut request = Request::new(tokio_stream::iter([message]));
    let keys = MetadataValue::from_bytes(&keys);
    request
        .metadata_mut()
        .insert_bin(STABLE_KEYS_METADATA, keys);
    request
}

async fn add_vector(source: &mut Client, row: usize) {
    let vector = AddVectorsRequest {
        vectors: unit_vectors(1, DIM, 11 + row as u64),
        dim: DIM as u32,
        ..Default::default()
    };
    source.add_vectors(keyed(row, vector)).await.unwrap();
}

/// A row with a document, `text of row <row>`, and its vector.
async fn add_document(source: &mut Client, row: usize) {
    let document = AddDocumentsRequest {
        text: format!("text of row {row}"),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    source.add_documents(keyed(row, document)).await.unwrap();
    add_vector(source, row).await;
}

async fn flush(source: &mut Client) {
    source.flush(FlushRequest {}).await.unwrap();
}

/// The text of every document among the first `rows` rows of the shard whose
/// slots start at `base`.
async fn texts(shard: &mut Client, base: u64, rows: u64) -> Vec<String> {
    let request = GetDocumentsRequest {
        doc_ids: (base..base + rows).collect(),
        ..Default::default()
    };
    let documents = shard.get_documents(request).await.unwrap().into_inner();
    documents.documents.into_iter().map(|d| d.text).collect()
}

/// Reshard the source at `path` into one child that takes its whole range:
/// the tail's first state and a client of the child, whose slots start at
/// [`CHILD_BASE`].
async fn start_tail(addr: String, path: &std::path::Path) -> (LiveReshardState, Client) {
    let gens = [resolve_gen(&pipestream_search::wal::wal_dir(path)).unwrap()];
    let out = path.with_extension("children");
    let runtime = tokio::runtime::Handle::current();
    let request = SplitRequest::new(&gens, 1, &out).slot_base(CHILD_BASE);
    let baseline = split_stable_logs_with(&request, &mut |documents| {
        let analyzed = analyze_batch_streams(NATIVE_ANALYSIS_BACKEND, documents, 1);
        tokio::task::block_in_place(|| runtime.block_on(analyzed)).map_err(|e| e.to_string())
    })
    .unwrap();
    let image = &baseline.images.children[0];
    let (child, client) = serve(image.vector_path.clone(), image.slot_offset).await;
    let source = LiveSource {
        addr,
        hash_lo: 0,
        hash_hi: u64::MAX,
        cutoff: baseline.source_cutoffs[0],
    };
    let child = LiveChild {
        addr: child,
        replica: None,
        hash_lo: 0,
        hash_hi: u64::MAX,
        slot_offset: image.slot_offset,
        base_vectors: 0,
        base_document_slots: 0,
        applied_vectors: 0,
        applied_documents: 0,
    };
    let state = initialize_live_reshard(source, 1, 2, vec![child]);
    (state.await.unwrap(), client)
}

const CHILD_BASE: u64 = 10_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tail_of_vectors_alone_runs_for_more_than_one_round() {
    let root = scratch::scratch_path(&format!("vector-only-tail-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("source.tv");
    let (addr, mut source) = empty_source(path.clone()).await;
    add_vector(&mut source, 0).await;
    flush(&mut source).await;
    let (mut state, _child) = start_tail(addr, &path).await;
    for row in 1..4 {
        add_vector(&mut source, row).await;
        flush(&mut source).await;
        state = catch_up_children_once(&state)
            .await
            .unwrap_or_else(|refusal| panic!("the round that brings row {row}: {refusal}"));
    }
    assert_eq!(state.children[0].applied_vectors, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_document_after_a_row_without_one_reaches_the_child() {
    let root = scratch::scratch_path(&format!("vector-only-row-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("source.tv");
    let (addr, mut source) = empty_source(path.clone()).await;
    add_document(&mut source, 0).await;
    flush(&mut source).await;
    let (state, mut child) = start_tail(addr, &path).await;

    add_vector(&mut source, 1).await;
    flush(&mut source).await;
    let state = catch_up_children_once(&state).await.unwrap();
    add_document(&mut source, 2).await;
    flush(&mut source).await;
    catch_up_children_once(&state).await.unwrap();

    let written = ["text of row 0", "text of row 2"];
    assert_eq!(texts(&mut source, 0, 3).await, written);
    assert_eq!(texts(&mut child, CHILD_BASE, 3).await, written);
}
