//! Every call of the node service against the fence of a shard. A write that
//! is not in the list below fails the first test, and one that does not ask
//! for the fence the second.

use super::fence::assert_fenced;
use super::open_row::{add_document, add_vector, delete_both_ways, Client};
use super::*;
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::{
    ApplyWalBindingRequest, CompactShardRequest, ExportSnapshotRequest, HealthRequest,
    InstallSnapshotFromRequest,
};

/// The calls that change the rows of a shard, its log, or how it reads them.
const WRITES: [&str; 9] = [
    "AddDocuments",
    "AddVectors",
    "ApplyWalBinding",
    "CommitReplacements",
    "CompactShard",
    "ConfigureVectorBackend",
    "DeleteDocuments",
    "IngestMapped",
    "InstallSnapshotFrom",
];

/// The calls that a fenced shard answers. `Flush` puts to disk what the shard
/// has taken, and `InstallSnapshot` answers every caller that it is not there.
const OTHERS: [&str; 33] = [
    "AggregateShard",
    "Bm25PhraseQuery",
    "Bm25Query",
    "Bm25QueryStream",
    "Bm25Rescore",
    "BrowseShard",
    "EvaluateBoolean",
    "ExactVectorRescore",
    "ExpandParents",
    "ExpandTermPrefix",
    "ExportSnapshot",
    "FetchValues",
    "Flush",
    "GetDocuments",
    "GetVectorBackend",
    "Health",
    "HybridShard",
    "InstallSnapshot",
    "QuantileCounts",
    "ReadWal",
    "RescoreMatryoshka",
    "ResolveFilterBitmap",
    "ResolveLexicalBitmap",
    "ResolveParents",
    "ResolveVectorBitmap",
    "ScoreSplade",
    "SearchShard",
    "ShardLegs",
    "StreamSearch",
    "StreamSnapshot",
    "SuggestTerms",
    "TermStats",
    "VectorRescore",
];

#[test]
fn every_call_of_a_node_is_a_write_or_is_not() {
    let descriptors = include_bytes!(concat!(env!("OUT_DIR"), "/search_descriptor.bin"));
    let pool = prost_reflect::DescriptorPool::decode(descriptors.as_slice()).unwrap();
    let service = pool
        .get_service_by_name("ai.protomolt.search.v1.NodeService")
        .unwrap();
    let mut calls: Vec<String> = service.methods().map(|m| m.name().to_string()).collect();
    calls.sort();
    let mut listed = [WRITES.as_slice(), OTHERS.as_slice()].concat();
    listed.sort();
    assert_eq!(calls, listed);
}

/// Send the write `call` to a shard with rows. `image` is an export of it.
pub(super) async fn send(
    client: &mut Client,
    call: &str,
    image: &str,
) -> Result<(), tonic::Status> {
    match call {
        "AddDocuments" => add_document(client, ROWS).await,
        "AddVectors" => add_vector(client, ROWS).await,
        "ApplyWalBinding" => {
            let binding = ApplyWalBindingRequest {
                plan_fingerprint: "plan".to_string(),
                body_path: "body".to_string(),
                ..Default::default()
            };
            client.apply_wal_binding(binding).await.map(|_| ())
        }
        "CommitReplacements" => delete_both_ways(client.clone()).await[1].clone(),
        "CompactShard" => {
            let compact = CompactShardRequest::default();
            client.compact_shard(compact).await.map(|_| ())
        }
        "ConfigureVectorBackend" => {
            let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
            let backend = embedded_backend_request(DIM, 4, &shift, &scale);
            client.configure_vector_backend(backend).await.map(|_| ())
        }
        "DeleteDocuments" => delete_both_ways(client.clone()).await[0].clone(),
        "IngestMapped" => client
            .ingest_mapped(tokio_stream::empty())
            .await
            .map(|_| ()),
        "InstallSnapshotFrom" => {
            let install = InstallSnapshotFromRequest {
                source: Some(Source::Directory(image.to_string())),
                ..Default::default()
            };
            client.install_snapshot_from(install).await.map(|_| ())
        }
        _ => panic!("no request for {call}"),
    }
}

/// What a shard takes after a split has fenced it is in no child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fenced_shard_refuses_every_write() {
    type Raise = fn(&NodeServiceImpl);
    let fences: [(&str, Raise); 2] = [
        ("retired", |node| node.fence_ingest("it moves".to_string())),
        ("draining", |node| {
            node.fence_new_rows("it moves".to_string())
        }),
    ];
    for (fence, raise) in fences {
        let dir = directory(&format!("every-write-{fence}"));
        let served = source(&dir).await;
        let mut client = NodeServiceClient::connect(served.addr).await.unwrap();
        let image = dir.join("image").display().to_string();
        let export = ExportSnapshotRequest {
            directory: image.clone(),
        };
        client.export_snapshot(export).await.unwrap();
        raise(&served.node);
        let before = client.health(HealthRequest {}).await.unwrap();
        for call in WRITES {
            let answer = send(&mut client, call, &image).await;
            assert_fenced(answer, &format!("{call} on a {fence} shard"));
        }
        let after = client.health(HealthRequest {}).await.unwrap();
        assert_eq!(after.into_inner(), before.into_inner(), "{fence}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The children get the mapping of the source with its log, and none that
/// comes after they were cut off from it.
#[tokio::test]
async fn a_fenced_shard_gets_no_mapping() {
    let dir = directory("late-mapping");
    let node = NodeServiceImpl::open(shard_config(Some(dir.join("source"))), None).unwrap();
    let (addr, _server) = serve_node(node.clone()).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    node.fence_ingest("it moves".to_string());
    let bound = send(&mut client, "ApplyWalBinding", "").await;
    assert_fenced(bound, "a mapping");
    node.lift_ingest_fence("it moves");
    send(&mut client, "ApplyWalBinding", "").await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}
