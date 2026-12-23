//! The services a coordinator listener mounts beside `SearchService`:
//! diagnostics and the document write service answer a bad token from the
//! request head, and diagnostics and cluster control hold a request small.

use std::sync::Arc;

use pipestream_search::authorization::{AccessPermit, Authorizer, PolicyAuthority};
use pipestream_search::collections::ClusterControlSet;
use pipestream_search::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use pipestream_search::document_catalog::AccessControlledCatalog;
use pipestream_search::document_write_service::DocumentWriteServiceImpl;
use pipestream_search::pb::storage::SourceResourceBinding;
use pipestream_search::pb::{
    AcceptDocumentRequest, AccessAction, DocumentWriteRequest, DocumentWriteServiceLimits,
    GetDocumentWriteTargetRequest, RegisterNodeRequest, SetRuntimeKnobRequest,
};
use pipestream_search::security::{PrincipalConfig, Principals};
use pipestream_search::{MAX_MESSAGE_BYTES, MAX_SEARCH_MESSAGE_BYTES};
use tonic::Code;

use super::{assert_handled, assert_too_large, bearer, call_at, guarded_set, TOKEN};

const SET_KNOB: &str = "/ai.protomolt.search.v1.DiagnosticsService/SetRuntimeKnob";
const REGISTER_NODE: &str = "/ai.protomolt.search.v1.ClusterControl/RegisterNode";
const WRITES: &str = "/ai.protomolt.search.v1.DocumentWriteService/";
const BOOKS: &str = "books";

/// The diagnostics service shares the listener and the tokens, so it
/// answers a bad token from the head too, and its requests are small.
#[tokio::test]
async fn diagnostics_refuse_a_bad_token_unread_and_hold_requests_small() {
    let server = || guarded_set().diagnostics().into_server(MAX_MESSAGE_BYTES);
    let oversized = SetRuntimeKnobRequest {
        name: "max_k".into(),
        value: "9".repeat(8 << 20),
    };
    for authorization in [None, Some("Bearer nope-nope-nope-nope-nope")] {
        let answer = call_at(server(), SET_KNOB, authorization, &oversized).await;
        assert_eq!(answer.status.code(), Code::Unauthenticated);
        assert_eq!(answer.pulled, 0, "{authorization:?}: of {}", answer.sent);
    }
    let answer = call_at(server(), SET_KNOB, Some(&bearer()), &oversized).await;
    assert_too_large(&answer, MAX_SEARCH_MESSAGE_BYTES, "a valid token");
    let small = SetRuntimeKnobRequest {
        name: "max_k".into(),
        value: "9".into(),
    };
    let answer = call_at(server(), SET_KNOB, Some(&bearer()), &small).await;
    assert_handled(&answer, "a small request");
    assert_eq!(answer.status.code(), Code::PermissionDenied);
}

/// Cluster control checks a certificate, not a token, and does so in its
/// handlers. Its requests are a few fields, so the ceiling is what bounds
/// a caller without one.
#[tokio::test]
async fn cluster_control_holds_a_request_to_the_small_ceiling() {
    let control = ClusterControlService::new(DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 60_000,
        replication_factor: 1,
        split_rows: 1_000_000,
        merge_rows: 1_000,
        compact_segments: 8,
        compact_tombstone_ppm: 100_000,
        history_limit: 8,
    }));
    let register = |node_id_bytes: usize| RegisterNodeRequest {
        node_id: "n".repeat(node_id_bytes),
        ..Default::default()
    };
    let over = register(MAX_SEARCH_MESSAGE_BYTES);
    let member = control.clone().into_server(MAX_MESSAGE_BYTES);
    let answer = call_at(member, REGISTER_NODE, None, &over).await;
    assert_too_large(&answer, MAX_SEARCH_MESSAGE_BYTES, "one control plane");
    let set = || ClusterControlSet::single(control.clone()).into_server(MAX_MESSAGE_BYTES);
    let answer = call_at(set(), REGISTER_NODE, None, &over).await;
    assert_too_large(&answer, MAX_SEARCH_MESSAGE_BYTES, "the control set");
    let answer = call_at(set(), REGISTER_NODE, None, &register(1024)).await;
    assert_handled(&answer, "a small request");
}

/// A write service over one catalog provisioned under `dir`, reading at
/// most `max_request_bytes` of a request, whose principals know one writer.
fn write_service(dir: &std::path::Path, max_request_bytes: u64) -> DocumentWriteServiceImpl {
    let actions = [AccessAction::Ingest, AccessAction::Admin];
    let policy = super::common::access_policy(&["reader"], &[BOOKS], &actions);
    let authority: Arc<dyn Authorizer> = Arc::new(PolicyAuthority::new(policy).unwrap());
    let admin =
        AccessPermit::acquire(authority.clone(), "reader", BOOKS, AccessAction::Admin).unwrap();
    let binding = SourceResourceBinding {
        format_version: 1,
        workspace: "test".into(),
        collection: BOOKS.into(),
    };
    let catalog =
        AccessControlledCatalog::create(&dir.join("source.redb"), &binding, &admin).unwrap();
    let principals = Principals::from_configs(&[PrincipalConfig {
        name: "reader".into(),
        token: TOKEN.into(),
        ..Default::default()
    }])
    .unwrap()
    .with_authorizer(authority);
    let limits = DocumentWriteServiceLimits {
        max_request_bytes,
        max_pending_bytes: max_request_bytes,
        max_in_flight: 1,
    };
    DocumentWriteServiceImpl::new(principals, vec![Arc::new(catalog)], limits).unwrap()
}

/// The document write service takes the same tokens. A write within its
/// request limit is read whole for a caller with a token, and not at all
/// for a caller without one.
#[tokio::test]
async fn document_writes_refuse_a_bad_token_unread() {
    const LIMIT: u64 = 1024 * 1024;
    let dir = super::dir::tempdir("write-head");
    let service = write_service(&dir, LIMIT);
    let write = DocumentWriteRequest {
        collection: BOOKS.into(),
        document: Some(AcceptDocumentRequest {
            contract_version: 2,
            document_key: vec![7; LIMIT as usize / 2],
            ..Default::default()
        }),
    };
    let accept = format!("{WRITES}AcceptDocument");
    for authorization in [None, Some("Bearer nope-nope-nope-nope-nope")] {
        let server = service.clone().into_server();
        let answer = call_at(server, &accept, authorization, &write).await;
        assert_eq!(answer.status.code(), Code::Unauthenticated);
        assert_eq!(answer.pulled, 0, "{authorization:?}: of {}", answer.sent);
    }
    let server = service.clone().into_server();
    let answer = call_at(server, &accept, Some(&bearer()), &write).await;
    assert_handled(&answer, "a write with a token");
    let target = GetDocumentWriteTargetRequest {
        collection: BOOKS.into(),
    };
    let path = format!("{WRITES}GetWriteTarget");
    let answer = call_at(service.into_server(), &path, Some(&bearer()), &target).await;
    assert_eq!(answer.status.code(), Code::Ok, "{:?}", answer.status);
}
