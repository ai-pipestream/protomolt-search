//! The console test cluster: two calibrated shards, a coordinator with
//! diagnostics and cluster control, and the console facade on loopback.

use super::*;
use pipestream_search::harness::TEST_MODEL;

const DIM: usize = 32;
const SHARD_DOCS: usize = 6;
const COURTS: [&str; 3] = ["ca9", "ca2", "scotus"];

pub(crate) struct Cluster {
    pub(crate) coordinator: String,
    pub(crate) nodes: Vec<String>,
    pub(crate) console: SocketAddr,
    pub(crate) _handles: Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
}

pub(crate) type ServerTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// Start shard `shard` of the two: calibrated, holding its six documents
/// (`zebra` on even ids, `year = id`, a court facet) and their vectors.
async fn start_shard(
    shard: usize,
    analysis: &str,
    corpus: &[f32],
    shift: &[f32],
    scale: &[f32],
) -> (String, ServerTask) {
    let (addr, handle) = start_empty_node(NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        slot_offset: (shard * SHARD_DOCS) as u64,
        analysis_addr: Some(analysis.to_string()),
        integer_fields: vec!["year".into()],
        facet_fields: vec!["court".into()],
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, shift, scale,
        ))
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(16);
    for i in 0..SHARD_DOCS {
        let id = shard * SHARD_DOCS + i;
        let text = if id.is_multiple_of(2) {
            format!("zebra document {id} about coffee")
        } else {
            format!("plain document {id} about tea")
        };
        tx.send(AddDocumentsRequest {
            text,
            integers: vec![IntegerValue {
                field: "year".into(),
                value: 2000 + id as i64,
            }],
            facets: vec![FacetValue {
                field: "court".into(),
                value: COURTS[id % 3].into(),
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    }
    drop(tx);
    client.add_documents(ReceiverStream::new(rx)).await.unwrap();
    let start = shard * SHARD_DOCS;
    let (vtx, vrx) = mpsc::channel(4);
    vtx.send(AddVectorsRequest::vectors_only(
        corpus[start * DIM..(start + SHARD_DOCS) * DIM].to_vec(),
        DIM as u32,
        TEST_MODEL,
    ))
    .await
    .unwrap();
    drop(vtx);
    pipestream_search::harness::add_vectors(&client, ReceiverStream::new(vrx))
        .await
        .unwrap();
    (addr, handle)
}

/// Serve a coordinator over `nodes` with the lexical backend, diagnostics
/// and cluster control on one loopback listener; return its address.
async fn start_coordinator(nodes: &[String], analysis: String) -> (String, ServerTask) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator_addr = format!("http://{}", listener.local_addr().unwrap());
    let half = u64::MAX / 2;
    let coordinator = CoordinatorServiceImpl::new(nodes.to_vec())
        .with_bm25(Some(analysis), Default::default())
        .with_topology_generation(1)
        .with_hot_topology(vec![Some((0, half)), Some((half + 1, u64::MAX))])
        .unwrap();
    // The coordinator listener serves diagnostics and cluster control
    // next to search, as the product's does (src/main.rs): one unnamed
    // member, no principals, an in-memory control plane bootstrapped from
    // the live topology.
    let diagnostics = CoordinatorDiagnostics::new(
        vec![(String::new(), coordinator.clone())],
        None,
        Arc::new(RecentRing::default()),
    )
    .into_server(MAX_MESSAGE_BYTES);
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 1,
        ..Default::default()
    });
    plane
        .bootstrap_topology(1, &coordinator.current_topology_routes())
        .unwrap();
    let control = ClusterControlService::new(plane)
        .with_coordinator(coordinator.clone())
        .into_server(MAX_MESSAGE_BYTES);
    let server = tokio::spawn(
        Server::builder()
            .add_service(CoordinatorServiceImpl::into_server(
                coordinator,
                MAX_MESSAGE_BYTES,
            ))
            .add_service(diagnostics)
            .add_service(control)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    (coordinator_addr, server)
}

/// Two shards of six documents (`zebra` on even ids, `year = id`, a
/// court facet), a coordinator with the lexical backend, and the facade
/// bound to loopback in-process.
pub(crate) async fn start() -> Cluster {
    let (analysis, mock) = start_mock_analysis().await;
    let corpus = unit_vectors(2 * SHARD_DOCS, DIM, 0xC0F_FEE);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let mut handles = vec![mock];
    let mut nodes = Vec::new();
    for shard in 0..2usize {
        let (addr, handle) = start_shard(shard, &analysis, &corpus, &shift, &scale).await;
        nodes.push(addr);
        handles.push(handle);
    }
    let (coordinator_addr, coordinator) = start_coordinator(&nodes, analysis).await;
    handles.push(coordinator);
    let console = Console::bind(ConsoleConfig {
        listen: "127.0.0.1:0".into(),
        coordinator: coordinator_addr.clone(),
        nodes: nodes.clone(),
        analysis: None,
        security: ToolClient::from_args(Vec::<String>::new()).unwrap(),
        allow_remote: false,
    })
    .await
    .unwrap()
    .with_raw_explorer()
    .unwrap();
    let console_addr = console.local_addr();
    tokio::spawn(async move {
        let _ = console.serve().await;
    });
    Cluster {
        coordinator: coordinator_addr,
        nodes,
        console: console_addr,
        _handles: handles,
    }
}
