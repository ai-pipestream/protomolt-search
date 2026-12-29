//! Every call of the node service against the fence of a shard. A write that
//! is not in the list below fails the first test, and one that does not ask
//! for the fence the second.

use std::sync::Arc;

use super::fence::assert_fenced;
use super::open_row::{add_document, add_vector, delete_a_row, replace_a_row, Client};
use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::node_service_server::NodeService;
use crate::pb::{
    AccessAction, AccessPolicy, ApplyWalBindingRequest, CollectionGrant, CollectionResource,
    CompactShardRequest, DeleteDocumentsRequest, ExportSnapshotRequest, HealthRequest,
    InstallSnapshotFromRequest,
};
use crate::replication::{ReplicaCursor, REPLICA_WRITE_METADATA};
use crate::security::{PrincipalConfig, Principals};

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
const OTHERS: [&str; 34] = [
    "AggregateShard",
    "Bm25PhraseQuery",
    "Bm25Query",
    "Bm25QueryStream",
    "Bm25Rescore",
    "BrowseShard",
    "CheckBackendRows",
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
async fn send(client: &mut Client, call: &str, image: &str) -> Result<(), tonic::Status> {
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
        "CommitReplacements" => replace_a_row(client).await,
        "CompactShard" => {
            let compact = CompactShardRequest::default();
            client.compact_shard(compact).await.map(|_| ())
        }
        "ConfigureVectorBackend" => {
            let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
            let backend = embedded_backend_request(DIM, 4, &shift, &scale);
            client.configure_vector_backend(backend).await.map(|_| ())
        }
        "DeleteDocuments" => delete_a_row(client).await,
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

type Raise = fn(&NodeServiceImpl);

/// What a shard takes after a split has fenced it is in no child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fenced_shard_refuses_every_write() {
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
            let refused = answer.as_ref().err().map(tonic::Status::message);
            let as_a_copy = refused.is_some_and(|why| why.contains("holds a copy"));
            assert!(!as_a_copy, "{call}: {refused:?}");
            assert_fenced(answer, &format!("{call} on a {fence} shard"));
        }
        // It is the primary, so nobody has anything to bring it.
        let replayed = client.delete_documents(delete_of_a_primary()).await;
        assert_fenced(
            replayed.map(|_| ()),
            &format!("a replay on a {fence} shard"),
        );
        let after = client.health(HealthRequest {}).await.unwrap();
        assert_eq!(after.into_inner(), before.into_inner(), "{fence}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// A write outside a stream can wait for the shard while the fence goes up. If
/// it had asked for the fence before, it would be in the source alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_waited_for_the_shard_meets_the_fence() {
    for call in [
        "ApplyWalBinding",
        "CommitReplacements",
        "DeleteDocuments",
        "InstallSnapshotFrom",
    ] {
        let dir = directory(&format!("waiting-{call}"));
        let served = source(&dir).await;
        let mut client = NodeServiceClient::connect(served.addr).await.unwrap();
        let image = image_of(&mut client, &dir).await;
        let before = client.health(HealthRequest {}).await.unwrap();
        install_at(Point::ShardAwaited, dir.join("source"), |node| {
            node.fence_ingest("it moves".to_string());
            Ok(())
        });
        assert_fenced(send(&mut client, call, &image).await, call);
        let after = client.health(HealthRequest {}).await.unwrap();
        assert_eq!(after.into_inner(), before.into_inner(), "{call}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Send every write to a copy of a shard, which refuses it for what it is.
/// Answers what became of the image, the one write that a copy can take.
async fn write_to_a_copy(client: &mut Client, image: &str) -> Result<(), tonic::Status> {
    let mut installed = None;
    for call in WRITES {
        let answer = send(client, call, image).await;
        if call == "InstallSnapshotFrom" {
            installed = Some(answer);
            continue;
        }
        let refused = answer.as_ref().err().map(tonic::Status::message);
        let names_it = refused.is_some_and(|why| why.contains("holds a copy"));
        assert!(names_it, "{call}: {refused:?}");
        assert_fenced(answer, call);
    }
    installed.expect("the image is one of the writes")
}

/// An export of the shard behind `client`.
async fn image_of(client: &mut Client, dir: &Path) -> String {
    let directory = dir.join("image").display().to_string();
    let export = ExportSnapshotRequest {
        directory: directory.clone(),
    };
    client.export_snapshot(export).await.unwrap();
    directory
}

/// It holds what its primary holds, so what it gets has to come from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_is_closed_for_clients_refuses_what_they_send() {
    let dir = directory("every-write-replica");
    let served = source(&dir).await;
    let mut client = NodeServiceClient::connect(served.addr).await.unwrap();
    let image = image_of(&mut client, &dir).await;
    // Its last row waits for a vector, which a source would take.
    add_document(&mut client, ROWS).await.unwrap();
    served.node.fence_new_rows("it moves".to_string());
    served.node.fence_clients("it moves".to_string());
    write_to_a_copy(&mut client, &image).await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A shard that waits for its recovery takes nothing, also from its primary.
/// Once it is a copy it stays one, whatever becomes of the other fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_with_another_fence_is_closed_for_both() {
    let moves: Raise = |node| node.fence_clients("it moves".to_string());
    let failed: Raise = |node| node.fence_ingest("a publication failed".to_string());
    for (case, fences) in [("older", [failed, moves]), ("newer", [moves, failed])] {
        let dir = directory(&format!("another-fence-{case}"));
        let served = source(&dir).await;
        let node = &served.node;
        let mut client = NodeServiceClient::connect(served.addr).await.unwrap();
        let image = image_of(&mut client, &dir).await;
        for raise in fences {
            raise(node);
        }
        let installed = write_to_a_copy(&mut client, &image).await;
        assert_fenced(installed, &format!("an image, {case}"));
        let replayed = client.delete_documents(delete_of_a_primary()).await;
        assert_fenced(replayed.map(|_| ()), &format!("a replay, {case}"));
        assert_eq!(node.ingest_fence().as_deref(), Some("a publication failed"));
        node.lift_ingest_fence("a publication failed");
        write_to_a_copy(&mut client, &image).await.unwrap();
        assert_eq!(node.ingest_fence().as_deref(), Some("it moves"));
        node.lift_ingest_fence("it moves");
        send(&mut client, "DeleteDocuments", "").await.unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// A client could set the mark of a catch-up as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_who_may_replay_a_log_writes_into_a_replica_that_is_closed_for_clients() {
    let dir = directory("who-replays");
    let served = source(&dir).await;
    let node = served.node.with_principals(writer_and_admin());
    node.fence_clients("it moves".to_string());
    for (sender, marked, let_in) in [
        ("writer", false, false),
        ("writer", true, false),
        ("admin", false, false),
        ("admin", true, true),
    ] {
        let mut delete = delete_of_a_primary();
        let token = format!("Bearer {sender}-token-0123456789");
        let metadata = delete.metadata_mut();
        metadata.insert("authorization", token.parse().unwrap());
        if !marked {
            metadata.remove(REPLICA_WRITE_METADATA);
        }
        let answer = NodeService::delete_documents(&node, delete).await;
        match let_in {
            true => assert_eq!(answer.unwrap().into_inner().deleted, 1),
            false => assert_fenced(answer.map(|_| ()), &format!("{sender}, {marked}")),
        }
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A delete as a catch-up sends it to a replica.
fn delete_of_a_primary() -> Request<DeleteDocumentsRequest> {
    let mut delete = Request::new(DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    });
    let mark = MetadataValue::from_static("1");
    delete.metadata_mut().insert(REPLICA_WRITE_METADATA, mark);
    delete
}

/// Two senders: one may add rows to every collection here, one may do it all.
fn writer_and_admin() -> Arc<Principals> {
    let senders = [
        ("writer", AccessAction::Ingest),
        ("admin", AccessAction::Admin),
    ];
    let configs = senders.map(|(name, _)| PrincipalConfig {
        name: name.to_string(),
        token: format!("{name}-token-0123456789"),
        ..Default::default()
    });
    let grants = senders.map(|(name, action)| CollectionGrant {
        principal: name.to_string(),
        workspace: "workspace".to_string(),
        actions: vec![action as i32],
        ..Default::default()
    });
    let policy = AccessPolicy {
        format_version: 3,
        revision: 1,
        resources: vec![CollectionResource {
            workspace: "workspace".to_string(),
            ..Default::default()
        }],
        grants: grants.into(),
    };
    let principals = Principals::from_configs(&configs).unwrap();
    Arc::new(principals.with_policy(policy).unwrap())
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

/// A primary logs its mapping before the first row, and a replica of it that
/// is closed for clients has to get it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_is_closed_for_clients_gets_the_mapping_of_its_primary() {
    let dir = directory("replayed-mapping");
    let mut ends = Vec::new();
    for end in ["primary", "replica"] {
        let node = NodeServiceImpl::open(shard_config(Some(dir.join(end))), None).unwrap();
        let (addr, _server) = serve_node(node.clone()).await;
        let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        ends.push((node, addr, client));
    }
    let [(_, primary, source), (node, replica, copy)] = ends.as_mut_slice() else {
        unreachable!("two were pushed");
    };
    send(source, "ApplyWalBinding", "").await.unwrap();
    node.fence_clients("it moves".to_string());
    assert_fenced(
        send(copy, "ApplyWalBinding", "").await,
        "a client's mapping",
    );
    let cursor = ReplicaCursor {
        primary: primary.clone(),
        replica: replica.clone(),
        ..Default::default()
    };
    let synced = crate::replication::sync_once(&cursor).await.unwrap();
    assert_eq!(synced.clock, 1, "the mapping is all that the log has");
    std::fs::remove_dir_all(&dir).unwrap();
}
