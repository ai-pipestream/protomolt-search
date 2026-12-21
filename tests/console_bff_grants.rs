//! End-to-end grant, visibility, field-disclosure, and named-collection checks
//! for the console's `/bff/v1` Connect surface and raw explorer routes.

mod common;

use std::{net::SocketAddr, sync::Arc};

use common::start_empty_node;
use pipestream_search::{
    analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND},
    authorization::PolicyAuthority,
    cel::compile_filter,
    collections::CollectionSet,
    console::{Console, ConsoleConfig},
    coordinator::CoordinatorServiceImpl,
    link::NodeLink,
    node::{NodeConfig, NodeServiceImpl},
    pb::{
        node_service_client::NodeServiceClient, search_service_client::SearchServiceClient,
        AccessAction, AccessPolicy, AddDocumentsRequest, ClusterHealthRequest, CollectionGrant,
        CollectionResource, DocLineage, DocumentVisibility, FacetValue, FieldAction, FieldGrant,
        FieldPermissions,
    },
    security::{PrincipalConfig, Principals, ToolClient},
    MAX_MESSAGE_BYTES,
};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{transport::Server, Code};

const BFF: &str = "/bff/v1/ai.protomolt.console.bff.v1.ConsoleBffService";
const READER_TOKEN: &str = "reader-token-0123456789abcdef";
const WRITER_TOKEN: &str = "writer-token-0123456789abcdef";

type Handle = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

async fn serve_set(set: CollectionSet) -> (String, Handle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let handle = tokio::spawn(
        Server::builder()
            .add_service(set.into_server(MAX_MESSAGE_BYTES))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    (addr, handle)
}

async fn bind_console(coordinator: &str, token: Option<&str>, raw_explorer: bool) -> SocketAddr {
    let args: Vec<String> = token
        .into_iter()
        .map(|t| format!("--bearer-token={t}"))
        .collect();
    let mut console = Console::bind(ConsoleConfig {
        listen: "127.0.0.1:0".into(),
        coordinator: coordinator.to_string(),
        nodes: Vec::new(),
        analysis: None,
        security: ToolClient::from_args(args).unwrap(),
        allow_remote: false,
    })
    .await
    .unwrap();
    if raw_explorer {
        console = console.with_raw_explorer().unwrap();
    }
    let addr = console.local_addr();
    tokio::spawn(console.serve());
    addr
}

async fn http_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> (u16, Value) {
    let payload = body.map(Value::to_string).unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status: u16 = String::from_utf8_lossy(&raw[..split])
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let text = String::from_utf8_lossy(&raw[split + 4..]).into_owned();
    (
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

async fn bff_ok(addr: SocketAddr, method: &str, body: Value) -> Value {
    let (status, resp) = http_call(addr, "POST", &format!("{BFF}/{method}"), Some(&body)).await;
    assert_eq!(status, 200, "{method}: {resp}");
    resp
}

async fn bff_denied(addr: SocketAddr, method: &str, body: Value) -> Value {
    let (status, resp) = http_call(addr, "POST", &format!("{BFF}/{method}"), Some(&body)).await;
    assert_eq!(status, 403, "{method}: {resp}");
    assert_eq!(resp["code"], "permission_denied", "{method}: {resp}");
    resp
}

fn doc_request(text: &str, audience: &str, parent_id: u64) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: text.into(),
        analysis: Some(body_spec()),
        facets: vec![FacetValue {
            field: "audience".into(),
            value: audience.into(),
        }],
        lineage: Some(DocLineage {
            parent_id,
            group_id: parent_id + 1000,
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn audience_shard(offset: u64, rows: [(&str, &str, u64); 2]) -> Arc<NodeServiceImpl> {
    let cfg = NodeConfig {
        slot_offset: offset,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        facet_fields: vec!["audience".into()],
        ..Default::default()
    };
    let node = Arc::new(NodeServiceImpl::new(None, cfg));
    let docs = rows.map(|(t, a, p)| doc_request(t, a, p));
    NodeLink::local(Arc::clone(&node))
        .add_documents(tokio_stream::iter(docs))
        .await
        .unwrap();
    node
}

async fn build_audience_shards() -> Vec<Arc<NodeServiceImpl>> {
    let s0 = [
        ("public zero coffee", "public", 100),
        ("classified one tea", "secret", 101),
    ];
    let s1 = [
        ("public ten espresso", "public", 110),
        ("classified eleven cocoa", "secret", 111),
    ];
    vec![audience_shard(0, s0).await, audience_shard(10, s1).await]
}

fn reader_grant(revision: u64, actions: &[FieldAction], disclose_identity: bool) -> AccessPolicy {
    AccessPolicy {
        format_version: 3,
        revision,
        resources: vec![CollectionResource {
            workspace: "work".into(),
            collection: String::new(),
        }],
        grants: vec![CollectionGrant {
            principal: "reader".into(),
            workspace: "work".into(),
            collection: String::new(),
            actions: vec![AccessAction::Search as i32],
            document_visibility: Some(DocumentVisibility {
                filter: compile_filter("audience == 'public'").unwrap(),
            }),
            field_permissions: Some(FieldPermissions {
                grants: vec![FieldGrant {
                    field: "body".into(),
                    actions: actions.iter().map(|&a| a as i32).collect(),
                }],
                disclose_document_identity: disclose_identity,
            }),
        }],
    }
}

fn two_principals(authority: Arc<PolicyAuthority>) -> Arc<Principals> {
    let entries =
        [("reader", READER_TOKEN), ("writer", WRITER_TOKEN)].map(|(name, token)| PrincipalConfig {
            name: name.into(),
            token: token.into(),
            ..Default::default()
        });
    Arc::new(
        Principals::from_configs(&entries)
            .unwrap()
            .with_authorizer(authority),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preview_documents_enforces_visibility_and_field_disclosure_without_node_dialing() {
    let coordinator = CoordinatorServiceImpl::with_local_nodes(build_audience_shards().await)
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default());
    let authority =
        Arc::new(PolicyAuthority::new(reader_grant(1, &[FieldAction::Disclose], false)).unwrap());
    let set = CollectionSet::single(coordinator).with_principals(two_principals(authority.clone()));
    let (coord_addr, _server) = serve_set(set).await;
    let console = bind_console(&coord_addr, Some(READER_TOKEN), false).await;

    let req = json!({ "docIds": ["0", "1", "10", "11", "999"], "maxChars": 10 });
    let body = bff_ok(console, "PreviewDocuments", req).await;
    assert_eq!(
        body["documents"],
        json!([
            { "docId": "0", "shard": 0, "snippet": "public zer", "truncated": true, "parentId": "0" },
            { "docId": "10", "shard": 0, "snippet": "public ten", "truncated": true, "parentId": "0" }
        ])
    );
    assert_eq!(body["unrouted"], json!(["999"]));
    assert!(!body.to_string().contains("classified"), "{body}");

    authority
        .replace(reader_grant(2, &[FieldAction::Disclose], true))
        .unwrap();
    let body = bff_ok(
        console,
        "PreviewDocuments",
        json!({ "docIds": ["0", "1", "10"] }),
    )
    .await;
    let docs = body["documents"].as_array().unwrap();
    assert_eq!(docs.len(), 2);
    assert_eq!(
        (&docs[0]["parentId"], &docs[1]["parentId"]),
        (&json!("100"), &json!("110"))
    );

    authority
        .replace(reader_grant(3, &[FieldAction::Use], true))
        .unwrap();
    for ids in [json!(["0"]), json!([])] {
        bff_denied(console, "PreviewDocuments", json!({ "docIds": ids })).await;
    }
}

async fn seed_tcp_collection(
    name: &str,
    shard_texts: &[&[&str]],
) -> (CoordinatorServiceImpl, Vec<Handle>) {
    let (mut addrs, mut handles, mut offset) = (Vec::new(), Vec::new(), 0u64);
    for texts in shard_texts {
        let (addr, handle) = start_empty_node(NodeConfig {
            slot_offset: offset,
            collection: name.into(),
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            ..Default::default()
        })
        .await;
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let reqs: Vec<AddDocumentsRequest> = texts
            .iter()
            .map(|t| AddDocumentsRequest {
                text: (*t).into(),
                analysis: Some(body_spec()),
                ..Default::default()
            })
            .collect();
        client
            .add_documents(tokio_stream::iter(reqs))
            .await
            .unwrap();
        offset += texts.len() as u64;
        addrs.push(addr);
        handles.push(handle);
    }
    let coord = CoordinatorServiceImpl::new(addrs)
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default())
        .with_collection(name);
    (coord, handles)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_collections_with_overlapping_ids_route_previews_and_default_health_summary() {
    let (alpha, mut handles) = seed_tcp_collection("alpha", &[&["alpha zero", "alpha one"]]).await;
    let (beta, bh) =
        seed_tcp_collection("beta", &[&["beta zero", "beta one"], &["beta two"]]).await;
    handles.extend(bh);
    let set = CollectionSet::named(
        vec![
            ("alpha".into(), alpha.with_topology_generation(3)),
            ("beta".into(), beta.with_topology_generation(7)),
        ],
        Some("beta".into()),
    )
    .unwrap();
    let (coord_addr, server) = serve_set(set).await;
    handles.push(server);
    let console = bind_console(&coord_addr, None, true).await;

    let alpha_req = json!({ "collection": "alpha", "docIds": ["0", "2"] });
    let alpha_prev = bff_ok(console, "PreviewDocuments", alpha_req).await;
    assert_eq!(alpha_prev["documents"][0]["snippet"], "alpha zero");
    assert_eq!(alpha_prev["unrouted"], json!(["2"]));

    for payload in [
        json!({ "collection": "beta", "docIds": ["0", "2"] }),
        json!({ "docIds": ["0", "2"] }),
    ] {
        let beta_prev = bff_ok(console, "PreviewDocuments", payload).await;
        assert_eq!(beta_prev["documents"][0]["snippet"], "beta zero");
        assert_eq!(beta_prev["documents"][1]["snippet"], "beta two");
        assert_eq!(beta_prev["documents"][1]["shard"], 1);
    }

    let summary = bff_ok(console, "HealthSummary", json!({})).await;
    assert_eq!(summary["shards"].as_array().unwrap().len(), 2);
    assert_eq!(summary["topologyGeneration"], "7");
    assert_eq!(summary["collections"], json!(["alpha", "beta"]));

    let (status, raw_health) = http_call(console, "GET", "/api/health", None).await;
    assert_eq!(
        (status, raw_health["targets"].as_array().unwrap().len()),
        (200, 3)
    );
    let alpha_raw = json!({ "collection": "alpha", "doc_ids": [0] });
    let (s_a, raw_a) = http_call(console, "POST", "/api/documents", Some(&alpha_raw)).await;
    let (s_b, raw_b) = http_call(
        console,
        "POST",
        "/api/documents",
        Some(&json!({ "doc_ids": [0] })),
    )
    .await;
    assert_eq!((s_a, s_b), (200, 200));
    assert_eq!(raw_a["documents"][0]["text"], "alpha zero");
    assert_eq!(raw_b["documents"][0]["text"], "beta zero");
}

fn named_search_policy() -> AccessPolicy {
    let grant = |principal: &str, col: &str, action: AccessAction| CollectionGrant {
        principal: principal.into(),
        workspace: "work".into(),
        collection: col.into(),
        actions: vec![action as i32],
        document_visibility: None,
        field_permissions: None,
    };
    let resources = ["alpha", "beta", "secret"]
        .into_iter()
        .map(|c| CollectionResource {
            workspace: "work".into(),
            collection: c.into(),
        })
        .collect();
    AccessPolicy {
        format_version: 3,
        revision: 1,
        resources,
        grants: vec![
            grant("reader", "alpha", AccessAction::Search),
            grant("reader", "beta", AccessAction::Search),
            grant("writer", "alpha", AccessAction::Ingest),
        ],
    }
}

async fn assert_cluster_health_refuses_reader(coord_addr: &str) {
    let channel = tonic::transport::Endpoint::from_shared(coord_addr.to_string())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let bearer = ToolClient::from_args([format!("--bearer-token={READER_TOKEN}")])
        .unwrap()
        .bearer();
    let mut client = SearchServiceClient::with_interceptor(channel, bearer);
    let err = client
        .cluster_health(ClusterHealthRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_only_principal_serves_collections_health_and_previews_without_admin() {
    let (alpha, mut handles) = seed_tcp_collection("alpha", &[&["alpha doc"]]).await;
    let (beta, bh) = seed_tcp_collection("beta", &[&["beta one"], &["beta two"]]).await;
    let (secret, sh) = seed_tcp_collection("secret", &[&["top secret"]]).await;
    handles.extend(bh);
    handles.extend(sh);
    let authority = Arc::new(PolicyAuthority::new(named_search_policy()).unwrap());
    let set = CollectionSet::named(
        vec![
            ("alpha".into(), alpha.with_topology_generation(2)),
            ("beta".into(), beta.with_topology_generation(5)),
            ("secret".into(), secret.with_topology_generation(9)),
        ],
        Some("beta".into()),
    )
    .unwrap()
    .with_principals(two_principals(authority));
    let (coord_addr, server) = serve_set(set).await;
    handles.push(server);
    assert_cluster_health_refuses_reader(&coord_addr).await;

    let reader = bind_console(&coord_addr, Some(READER_TOKEN), false).await;
    let listed = bff_ok(reader, "ListCollections", json!({})).await;
    assert_eq!(
        listed["collections"],
        json!([
            { "name": "alpha", "shards": 1, "liveDocs": "1" },
            { "name": "beta", "shards": 2, "liveDocs": "2" }
        ])
    );
    let health = bff_ok(reader, "HealthSummary", json!({})).await;
    assert_eq!(health["topologyGeneration"], "5");
    assert_eq!(health["collections"], json!(["alpha", "beta"]));
    let preview = bff_ok(
        reader,
        "PreviewDocuments",
        json!({ "collection": "alpha", "docIds": ["0"] }),
    )
    .await;
    assert_eq!(preview["documents"][0]["snippet"], "alpha doc");

    let secret_err = bff_denied(reader, "HealthSummary", json!({ "collection": "secret" })).await;
    let missing_err = bff_denied(reader, "HealthSummary", json!({ "collection": "missing" })).await;
    assert_eq!(secret_err, missing_err);
    bff_denied(
        reader,
        "PreviewDocuments",
        json!({ "collection": "secret", "docIds": ["0"] }),
    )
    .await;

    let writer = bind_console(&coord_addr, Some(WRITER_TOKEN), false).await;
    bff_denied(writer, "ListCollections", json!({})).await;
    bff_denied(writer, "HealthSummary", json!({})).await;
    bff_denied(
        writer,
        "PreviewDocuments",
        json!({ "collection": "alpha", "docIds": ["0"] }),
    )
    .await;
}
