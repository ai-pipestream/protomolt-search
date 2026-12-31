//! Every write call of the node service, each sent once with a request it
//! would act on, for the tests that check a fenced shard refuses them.
//! `WRITES` is the list a pin in `tests/split_fence_restart.rs` checks
//! against the service's descriptor, so a write call added later fails
//! that pin until it is listed here and fenced.

use std::path::Path;

use pipestream_search::analyzer::body_spec;
use pipestream_search::pb::install_snapshot_from_request::Source;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, ApplyWalBindingRequest, CommitReplacementsRequest,
    CompactShardRequest, DeleteDocumentsRequest, IngestMappedRequest, InstallSnapshotFromRequest,
    Replacement,
};
use tonic::transport::Channel;

/// The node service calls that change a shard's rows, their binding or
/// its vector backend.
pub const WRITES: [&str; 9] = [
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

pub type Outcome = Result<(), tonic::Status>;

/// Each of [`WRITES`], in that order, with its result. `image` is a
/// snapshot repository an install would bring back; `dims` the shard's
/// vector width.
pub async fn send_every_write(
    client: &mut NodeServiceClient<Channel>,
    image: &Path,
    dims: usize,
) -> Vec<(&'static str, Outcome)> {
    let mut out = Vec::new();
    let document = AddDocumentsRequest {
        text: "court opinion added after the fence".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let r = client.add_documents(tokio_stream::iter([document])).await;
    out.push(("AddDocuments", r.map(drop)));
    let vector = AddVectorsRequest::vectors_only(
        vec![0.5; dims],
        dims as u32,
        pipestream_search::harness::TEST_MODEL,
    );
    let r = client.add_vectors(tokio_stream::iter([vector])).await;
    out.push(("AddVectors", r.map(drop)));
    let binding = ApplyWalBindingRequest {
        plan_fingerprint: "plan".into(),
        body_path: "body".into(),
        ..Default::default()
    };
    out.push((
        "ApplyWalBinding",
        client.apply_wal_binding(binding).await.map(drop),
    ));
    let replace = CommitReplacementsRequest {
        replacements: vec![Replacement {
            old_doc_id: 1,
            new_doc_id: 2,
        }],
        expected_wal_generation: None,
    };
    out.push((
        "CommitReplacements",
        client.commit_replacements(replace).await.map(drop),
    ));
    let r = client.compact_shard(CompactShardRequest::default()).await;
    out.push(("CompactShard", r.map(drop)));
    let r = client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            dims,
            4,
            &vec![0.0; dims],
            &vec![1.0; dims],
        ))
        .await;
    out.push(("ConfigureVectorBackend", r.map(drop)));
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![0],
        expected_wal_generation: None,
    };
    out.push((
        "DeleteDocuments",
        client.delete_documents(delete).await.map(drop),
    ));
    let r = client
        .ingest_mapped(tokio_stream::iter([IngestMappedRequest::default()]))
        .await;
    out.push(("IngestMapped", r.map(drop)));
    let install = InstallSnapshotFromRequest {
        source: Some(Source::Directory(image.display().to_string())),
        ..Default::default()
    };
    out.push((
        "InstallSnapshotFrom",
        client.install_snapshot_from(install).await.map(drop),
    ));
    out
}

/// Every write refused with `FAILED_PRECONDITION` naming the fence and
/// `reason`.
pub fn assert_all_fenced(results: Vec<(&'static str, Outcome)>, reason: &str) {
    let names: Vec<&str> = results.iter().map(|(name, _)| *name).collect();
    assert_eq!(names, WRITES, "a write call is not exercised");
    for (call, result) in results {
        let error = result.expect_err(call);
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{call}: {error:?}"
        );
        assert!(
            error.message().contains("ingest is fenced"),
            "{call}: {error:?}"
        );
        // The primary takes no image over its rows, whether a split runs or not.
        let is_the_primary =
            call == "InstallSnapshotFrom" && error.message().contains("this copy is the primary");
        assert!(
            is_the_primary || error.message().contains(reason),
            "{call}: {error:?}"
        );
    }
}
