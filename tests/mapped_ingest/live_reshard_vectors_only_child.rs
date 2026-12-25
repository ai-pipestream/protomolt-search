//! A live reshard whose one child has a vector and no document yet.

use super::live_and_replay_reshard::{
    routed_mapped_range, spawn_live_reshard_children, split_mapped_baseline,
};
use super::*;

use pipestream_search::coordinator::stable_routing_hash;
use pipestream_search::pb::AddVectorsRequest;
use pipestream_search::replication::{encode_stable_keys, STABLE_KEYS_METADATA};

type Client = NodeServiceClient<tonic::transport::Channel>;

/// The stable key of a routed document.
fn key_of(request: &mut IngestMappedRequest) -> &mut Vec<u8> {
    match &mut request.payload {
        Some(ingest_mapped_request::Payload::RoutedDocument(routed)) => &mut routed.stable_key,
        _ => panic!("a routed document"),
    }
}

/// A key that routes to the other half of the hash range than `key`.
fn key_on_the_other_child(key: &[u8]) -> Vec<u8> {
    let half = |key: &[u8]| stable_routing_hash(key) >> 63;
    (0..)
        .map(|i| format!("law.v1.Case/other-{i}").into_bytes())
        .find(|other| half(other) != half(key))
        .unwrap()
}

async fn write_mapped<const N: usize>(shard: &mut Client, requests: [IngestMappedRequest; N]) {
    let requests = tokio_stream::iter(requests);
    shard.ingest_mapped(requests).await.unwrap();
}

/// Add a row that is only a vector, under `key`.
async fn write_vector(shard: &mut Client, key: &[u8]) {
    let vector = AddVectorsRequest::vectors_only(
        unit_vectors(1, DIM, 3),
        DIM as u32,
        pipestream_search::harness::TEST_MODEL,
    );
    let mut request = Request::new(tokio_stream::iter([vector]));
    let keys = encode_stable_keys(&[key.to_vec()]).unwrap();
    let keys = tonic::metadata::MetadataValue::from_bytes(&keys);
    request
        .metadata_mut()
        .insert_bin(STABLE_KEYS_METADATA, keys);
    shard.add_vectors(request).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_with_a_vector_and_no_document_takes_its_first_document() {
    let (analysis, _mock) = start_mock_analysis().await;
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("tvmapped_live_vectors_only_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("source.tv");
    let config = NodeConfig {
        index_path: Some(path.clone()),
        wal: true,
        wal_buckets: 8,
        ..case_node_config(analysis.clone())
    };
    let (addr, _source) = start_empty_node(config).await;
    seed_calibration(&addr).await;
    let mut source = NodeServiceClient::connect(addr.clone()).await.unwrap();

    let [bind, mut first, mut next] = routed_mapped_range(0, 2).try_into().unwrap();
    let other = key_on_the_other_child(key_of(&mut first));
    *key_of(&mut next) = other.clone();
    write_mapped(&mut source, [bind.clone()]).await;
    write_vector(&mut source, &other).await;
    write_mapped(&mut source, [bind.clone(), first]).await;
    source.flush(FlushRequest {}).await.unwrap();

    let baseline = split_mapped_baseline(&path, &root.join("children"), &analysis);
    let images = &baseline.images.children;
    let mut rows = [0, 1].map(|i| (images[i].num_vectors, images[i].num_documents));
    rows.sort_unstable();
    assert_eq!(rows, [(1, 0), (1, 1)]);
    let (children, _children) = spawn_live_reshard_children(images, &analysis).await;
    let live_source = LiveSource {
        addr,
        hash_lo: 0,
        hash_hi: u64::MAX,
        cutoff: baseline.source_cutoffs[0],
    };
    let state = initialize_live_reshard(live_source, 1, 2, children);
    let state = state.await.unwrap();
    // The first document of the child that has only the vector.
    write_mapped(&mut source, [bind, next]).await;
    let sealed = source.flush(FlushRequest {}).await;
    sealed.expect("the source seals the same rows");
    let first = catch_up_children_once(&state).await;
    let retried = catch_up_children_once(&state).await;
    let refused: Vec<String> = [first, retried]
        .into_iter()
        .filter_map(Result::err)
        .collect();
    assert!(refused.is_empty(), "the tail and its retry: {refused:#?}");
    std::fs::remove_dir_all(root).ok();
}
