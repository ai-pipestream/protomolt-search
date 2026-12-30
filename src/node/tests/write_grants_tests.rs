//! Which writes of clients a shard takes under a control plane.

use std::sync::Arc;

use super::*;
use crate::harness::{embedded_backend_request, fit_calibration, unit_vectors};
use crate::pb::{NodeLease, WriteGrant};

const DIM: usize = 16;
/// Longer than any test takes.
const LONG_MS: u64 = 3_600_000;

/// A shard `s0` whose node goes by the grants.
fn node() -> (NodeServiceImpl, Arc<WriteGrants>) {
    let node = NodeServiceImpl::new(None, NodeConfig::default());
    let grants = Arc::new(WriteGrants::default());
    node.go_by_grants("s0", &grants);
    (node, grants)
}

fn lease(lease_ms: u64, granted: &[(&str, bool)]) -> NodeLease {
    let grants = granted
        .iter()
        .map(|&(shard_id, outlasts_lease)| WriteGrant {
            shard_id: shard_id.into(),
            outlasts_lease,
        });
    NodeLease {
        lease_ms,
        write_grants: grants.collect(),
        ..Default::default()
    }
}

/// Go by a lease that has ended when this returns.
fn go_by_an_ended_one(grants: &WriteGrants, granted: &[(&str, bool)]) {
    grants.go_by(&lease(1, granted), HostTime::now());
    std::thread::sleep(std::time::Duration::from_millis(2));
}

/// What ends a call whose client says nothing more; a call that goes on for
/// good fails the test.
async fn ended(
    call: impl std::future::Future<Output = Result<(), tonic::Status>>,
) -> tonic::Status {
    let minute = std::time::Duration::from_secs(60);
    let ended = tokio::time::timeout(minute, call).await;
    ended.expect("the call goes on").unwrap_err()
}

fn refusal(node: &NodeServiceImpl) -> String {
    let refused = node.check_fence_for(Brings::Other).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    refused.message().to_string()
}

/// Each refusal says what a loader can do about it.
#[test]
fn a_shard_takes_writes_when_the_lease_says_so() {
    let (node, grants) = node();
    assert!(refusal(&node).contains("has no lease from its control plane yet"));
    grants.go_by(&lease(LONG_MS, &[("s1", true)]), HostTime::now());
    let why = refusal(&node);
    assert!(why.contains("does not name this node"), "{why}");
    assert!(why.contains("the shard's present route"), "{why}");
    grants.go_by(&lease(LONG_MS, &[("s0", false)]), HostTime::now());
    node.check_fence_for(Brings::Other).unwrap();

    go_by_an_ended_one(&grants, &[("s0", false)]);
    let why = refusal(&node);
    assert!(why.contains("its lease has ended"), "{why}");
    assert!(why.contains("the shard's present route"), "{why}");
    go_by_an_ended_one(&grants, &[("s0", true)]);
    node.check_fence_for(Brings::Other).unwrap();
    grants.give_up("s0");
    assert!(refusal(&node).contains("does not name this node"));
}

/// Another copy brings the shard up to date, or its own node rewrites it.
#[test]
fn what_is_not_from_a_client_needs_no_right() {
    let (node, _) = node();
    for brings in [
        Brings::OwnLog,
        Brings::Replay(None),
        Brings::Image(None),
        Brings::Rewrite,
    ] {
        node.check_fence_for(brings).unwrap();
    }
    for part in [RowPart::Document, RowPart::Vector] {
        node.check_fence_for(Brings::Part(part)).unwrap_err();
    }
}

/// The plane counts on what a lease has said until it hears that the node has a
/// later one, so the node tells it at once.
#[test]
fn a_lease_that_takes_something_back_is_known() {
    let had: [(&[(&str, bool)], bool); 5] = [
        (&[("s0", true), ("s1", false)], false),
        (&[("s0", true), ("s1", true)], false),
        (&[("s0", true)], true),
        (&[("s0", false), ("s1", false)], true),
        (&[], true),
    ];
    for (next, takes_back) in had {
        let grants = WriteGrants::default();
        let first = lease(LONG_MS, &[("s0", true), ("s1", false)]);
        assert!(!grants.go_by(&first, HostTime::now()));
        let taken = grants.go_by(&lease(LONG_MS, next), HostTime::now());
        assert_eq!(taken, takes_back, "{next:?}");
    }
}

/// The node stood still, or the write took long: another node can have the shard
/// when the client would get its yes.
#[tokio::test]
async fn a_write_is_not_confirmed_once_the_lease_has_ended() {
    let (node, grants) = node();
    let brings = Brings::Part(RowPart::Document);
    grants.go_by(&lease(LONG_MS, &[("s0", false)]), HostTime::now());
    node.check_fence_for(brings).unwrap();
    go_by_an_ended_one(&grants, &[("s0", false)]);
    let refused = node.confirmed(brings, "yes").unwrap_err();
    assert!(refused.message().contains("its lease has ended"));

    grants.go_by(&lease(LONG_MS, &[("s0", false)]), HostTime::now());
    let served = async {
        go_by_an_ended_one(&grants, &[("s0", false)]);
        Ok("yes")
    };
    let refused = node.for_stream(brings).unless_fenced(served).await;
    let refused = refused.unwrap_err();
    assert!(refused.message().contains("its lease has ended"));
}

/// A client can keep a stream open for as long as it wants and send nothing.
#[tokio::test]
async fn an_open_stream_ends_with_the_lease() {
    let (node, grants) = node();
    let stream = node.for_stream(Brings::Part(RowPart::Document));
    let short = lease(20, &[("s0", false)]);
    grants.go_by(&short, HostTime::now());
    let refused = ended(stream.unless_fenced(std::future::pending())).await;
    assert!(refused.message().contains("its lease has ended"));

    // One that is renewed goes on, and ends when the shard goes to another node.
    grants.go_by(&lease(LONG_MS, &[("s0", false)]), HostTime::now());
    let renewals = async {
        tokio::task::yield_now().await;
        grants.go_by(&lease(LONG_MS, &[("s0", true)]), HostTime::now());
        tokio::task::yield_now().await;
        grants.go_by(&lease(LONG_MS, &[]), HostTime::now());
    };
    let silent = ended(stream.unless_fenced(std::future::pending()));
    let (refused, ()) = tokio::join!(silent, renewals);
    assert!(refused.message().contains("does not name this node"));
}

/// The clock of the plane can run faster than that of the node.
#[test]
fn a_node_counts_a_lease_shorter_than_the_plane_does() {
    let grants = WriteGrants::default();
    // The two clocks can be a second apart after 1,000 seconds.
    grants.go_by(&lease(1_000_000, &[("s0", false)]), HostTime::now());
    let left = std::time::Duration::from_secs(999);
    assert!(grants.ends_within(left));
}

/// The rows of `node`, one for each text, with their documents alone.
fn add_documents(node: &NodeServiceImpl, texts: [&str; 3]) {
    let mut guard = write_shard(&node.state);
    for text in texts {
        let analysis = Some(crate::analyzer::body_spec());
        let analyzed = crate::analyzer::analyze_document_native(text, analysis.as_ref()).unwrap();
        let row = MaterializedDocument {
            doc: AddDocumentsRequest {
                text: text.into(),
                analysis,
                ..Default::default()
            },
            analyzed,
            vector: None,
            stable_routing_key: None,
        };
        node.apply_document_locked(&mut guard, row, &mut 0, &mut 0)
            .unwrap();
    }
}

/// A lease that ends once the node has let one write in.
fn ends_after_a_look(grants: &WriteGrants) {
    grants.go_by(&lease(LONG_MS, &[("s0", false)]), HostTime::now());
    grants.end_after(1);
}

fn assert_ended<T: std::fmt::Debug>(answer: Result<T, tonic::Status>) {
    let refused = answer.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    let why = refused.message();
    assert!(why.contains("its lease has ended"), "{why}");
}

/// The lease ends while the shard does what the call asks for. Only the answer is a
/// refusal then.
#[tokio::test]
async fn a_changed_row_is_not_confirmed_once_the_lease_has_ended() {
    let (node, grants) = node();
    add_documents(&node, ["one", "two", "three"]);
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    };
    ends_after_a_look(&grants);
    assert_ended(node.delete_documents(Request::new(delete)).await);
    let replacement = Replacement {
        old_doc_id: 1,
        new_doc_id: 2,
    };
    let replace = CommitReplacementsRequest {
        replacements: vec![replacement],
        ..Default::default()
    };
    ends_after_a_look(&grants);
    assert_ended(node.commit_replacements(Request::new(replace)).await);
    let live = read_shard(&node.state).live_docs.clone();
    let deleted = [0, 1, 2].map(|row| live.is_deleted(row));
    assert_eq!(deleted, [true, true, false]);
}

/// As above, for what a shard is set up with.
#[tokio::test]
async fn a_setup_is_not_confirmed_once_the_lease_has_ended() {
    let (node, grants) = node();
    let binding = crate::pb::ApplyWalBindingRequest {
        plan_fingerprint: "plan".into(),
        body_path: "body".into(),
        ..Default::default()
    };
    ends_after_a_look(&grants);
    assert_ended(node.apply_wal_binding(Request::new(binding)).await);
    // The first call sets the backend up, and the second one finds it so.
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    for _ in 0..2 {
        let backend = embedded_backend_request(DIM, 4, &shift, &scale);
        ends_after_a_look(&grants);
        assert_ended(node.configure_vector_backend(Request::new(backend)).await);
        assert!(read_shard(&node.state).index.is_some());
    }
}
