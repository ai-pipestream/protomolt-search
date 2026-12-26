//! What a node tells the control plane of the analyzers of a shard. The plane
//! compares two copies, or a shard and its split children, by it.

use std::path::Path;

use tonic::Request;

use crate::analyzer::{analysis_fingerprint, body_spec, TURBO_ANALYSIS_BACKEND};
use crate::harness::serve_node;
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{AddDocumentsRequest, AnalysisSpec, ClusterPlan, DocumentField, FlushRequest};

use super::{NodeAgent, NodeAgentConfig, ServedShard};

/// Where the one row of the shard is when the node reports it.
#[derive(Clone, Copy, Debug)]
enum Row {
    Sealed,
    InTheTail,
    OnTheHeap,
}

fn agent_over(dir: &Path, shard: ServedShard) -> NodeAgent {
    let config = NodeAgentConfig {
        node_id: "a".to_string(),
        control_addr: "http://127.0.0.1:1".to_string(),
        collection: String::new(),
        failure_domain: "rack-a".to_string(),
        data_dir: dir.join("data"),
        node_addr: "http://127.0.0.1:1".to_string(),
        advertise_host: "127.0.0.1".to_string(),
        replica_listen: "127.0.0.1:0".parse().unwrap(),
        lease_ms: 60_000,
        report_ms: 10_000,
        reconcile_ms: 10_000,
        lag_bound: 0,
        scan_parallel: 1,
        template: NodeConfig::default(),
        phrase_index: None,
        tls: None,
        keepalive: Default::default(),
        max_message_bytes: crate::MAX_MESSAGE_BYTES,
    };
    NodeAgent::new(config, vec![shard])
}

/// What a node reports of the body and the title of a shard with one row.
/// The row has a title only if there is one, and it names these analyzers.
async fn reported(
    row: Row,
    body: Option<AnalysisSpec>,
    title: Option<Option<AnalysisSpec>>,
) -> String {
    let dir = std::env::temp_dir().join(format!("node-agent-report-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let on_disk = !matches!(row, Row::OnTheHeap);
    let config = NodeConfig {
        index_path: on_disk.then(|| dir.join("source")),
        analysis_addr: Some(TURBO_ANALYSIS_BACKEND.to_string()),
        bm25_fields: vec!["body".into(), "title".into()],
        ..Default::default()
    };
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, _server) = serve_node(node.clone()).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let title = title.map(|analysis| DocumentField {
        field: "title".into(),
        text: "a title".into(),
        analysis,
    });
    let document = AddDocumentsRequest {
        text: "a document".into(),
        analysis: body,
        fields: title.into_iter().collect(),
        ..Default::default()
    };
    let documents = Request::new(tokio_stream::iter([document]));
    client.add_documents(documents).await.unwrap();
    if matches!(row, Row::Sealed) {
        client.flush(FlushRequest {}).await.unwrap();
    }
    let shard = ServedShard::configured("s0", node, addr, Some((0, u64::MAX)));
    let agent = agent_over(&dir, shard);
    let shard = agent.served("s0").unwrap();
    let state = agent.replica_state(&shard, &ClusterPlan::default()).await;
    let state = state.unwrap().unwrap();
    assert_eq!(state.rows, 1);
    std::fs::remove_dir_all(&dir).unwrap();
    state.analysis_fingerprint
}

/// A field that no row uses agrees with any in the control plane. Text of
/// which no row names the analyzer does not: the backend's own one cut it.
#[tokio::test]
async fn text_without_a_named_analyzer_is_not_reported_as_an_unused_field() {
    let named = format!("{:016x}", analysis_fingerprint(Some(&body_spec())));
    let unused = "0000000000000000";
    for row in [Row::Sealed, Row::InTheTail, Row::OnTheHeap] {
        for (body, title, expected) in [
            (Some(body_spec()), None, format!("{named},{unused}")),
            (Some(body_spec()), Some(None), format!("{named},unnamed")),
            (None, None, format!("unnamed,{unused}")),
            (None, Some(Some(body_spec())), format!("unnamed,{named}")),
        ] {
            assert_eq!(reported(row, body, title).await, expected, "{row:?}");
        }
    }
}
