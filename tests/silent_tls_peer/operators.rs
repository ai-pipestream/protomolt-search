//! The dials of the tools and commands that an operator runs, and of a cutover.

use pipestream_search::config::{ShardMap, ShardMapShard};
use pipestream_search::coordinator::FleetReadiness;
use pipestream_search::pb::search_service_client::SearchServiceClient;
use pipestream_search::replication::{atomic_live_cutover, LiveChild, LiveReshardState};
use pipestream_search::security::ToolClient;
use tokio::io::AsyncReadExt;
use tonic::Code;

use super::*;

/// The flags of the certificates that a [`Gate`] wants to see.
fn tls_flags() -> Vec<String> {
    let certs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/certs");
    let file = |flag: &str, name: &str| format!("--{flag}={}", certs.join(name).display());
    vec![
        file("tls-ca", "ca.pem"),
        file("tls-client-cert", "client.pem"),
        file("tls-client-key", "client.key.pem"),
        "--tls-domain=localhost".to_string(),
    ]
}

/// The first dial ends, and the next one reaches the server. A caller that waits for a
/// server to come up reads from the error that it is not there yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tool_reaches_its_server_again() {
    let tool = ToolClient::from_args(tls_flags()).unwrap();
    let connects = async {
        let (gate, _dir) = gated_node("silent-tls-tool-connect").await;
        let first = tokio::time::timeout(LONG, tool.connect(&gate.addr)).await;
        first.expect("the tool waits for good").unwrap_err();
        tool.connect(&gate.addr).await.unwrap();
    };
    let calls = async {
        let (gate, _dir) = gated_node("silent-tls-tool-call").await;
        let mut client = SearchServiceClient::new(tool.channel(&gate.addr).unwrap());
        let health = client.cluster_health(ClusterHealthRequest::default());
        let first = tokio::time::timeout(LONG, health).await;
        let first = first.expect("the call waits for good").unwrap_err();
        assert_eq!(first.code(), Code::Unavailable, "{first}");
        let health = client.cluster_health(ClusterHealthRequest::default());
        let health = health.await.unwrap_err();
        assert_eq!(health.code(), Code::Unimplemented, "{health}");
    };
    tokio::join!(connects, calls);
}

/// A server that stops while it is dialed closes the connection halfway. It is not there
/// yet for a caller that waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dial_that_ends_halfway_is_worth_another() {
    let tool = ToolClient::from_args(tls_flags()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("https://{}", listener.local_addr().unwrap());
    let closes = tokio::spawn(async move {
        loop {
            let (mut dialed, _) = listener.accept().await.unwrap();
            // The first bytes of the handshake.
            dialed.read_exact(&mut [0; 5]).await.unwrap();
        }
    });
    let not_yet = FleetReadiness::coordinator_not_serving_yet;
    let error = tool.dial(&addr).await.unwrap_err();
    assert!(not_yet(error.as_ref()), "{error:?}");
    let mut client = SearchServiceClient::new(tool.channel(&addr).unwrap());
    let health = client.cluster_health(ClusterHealthRequest::default());
    let error = health.await.unwrap_err();
    assert!(not_yet(&error), "{error:?}");
    closes.abort();
}

/// A cutover that can't reach the coordinator ends, with the shard map as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_ends() {
    let (gate, _rows) = gated_node("silent-tls-cutover").await;
    let source = "https://127.0.0.1:9";
    let map = ShardMap {
        generation: 1,
        shards: vec![ShardMapShard {
            addr: source.into(),
            replica: None,
            slot_offset: 0,
            slot_limit: None,
            hash_lo: Some(0),
            hash_hi: Some(u64::MAX),
            placement: None,
        }],
        placement: None,
        derived: Vec::new(),
    };
    let dir = tempdir("silent-tls-cutover-map");
    let path = dir.join("map.toml");
    std::fs::write(&path, toml::to_string(&map).unwrap()).unwrap();
    let state = LiveReshardState {
        source: source.into(),
        source_hash_lo: 0,
        source_hash_hi: u64::MAX,
        source_wal_generation: 1,
        source_clock: 0,
        source_log_id: "log".into(),
        old_topology_generation: 1,
        new_topology_generation: 2,
        children: vec![LiveChild {
            addr: "https://127.0.0.1:10".into(),
            replica: None,
            hash_lo: 0,
            hash_hi: u64::MAX,
            slot_offset: 0,
            base_vectors: 0,
            base_document_slots: 0,
            applied_vectors: 0,
            applied_documents: 0,
        }],
    };
    let state_path = dir.join("state.toml");
    let cutover = atomic_live_cutover(&gate.addr, &state, &state_path, &path);
    let ended = tokio::time::timeout(LONG, cutover).await;
    let error = ended.expect("the cutover waits for good").unwrap_err();
    assert!(error.starts_with("freeze topology writes"), "{error}");
    assert_eq!(gate.silent.load(Ordering::SeqCst), 0);
    let kept = std::fs::read_to_string(&path).unwrap();
    assert_eq!(kept, toml::to_string(&map).unwrap());
}

/// The command as an operator starts it.
#[cfg(feature = "raft")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_ends() {
    use pipestream_search::test_support::ForkGuarded;

    let (gate, _rows) = gated_node("silent-tls-command").await;
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_pipestream-search"));
    let addr = gate.addr.trim_start_matches("https://");
    command.arg("raft-status").arg(format!("--addr={addr}"));
    command.args(tls_flags());
    for (key, _) in std::env::vars() {
        if key.starts_with("PIPESTREAM_SEARCH_") {
            command.env_remove(key);
        }
    }
    command.stdout(std::process::Stdio::null());
    command.stderr(std::process::Stdio::null());
    let mut child = command.spawn_guarded().unwrap();
    let ended = async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let ended = tokio::time::timeout(LONG, ended).await;
    if ended.is_err() {
        child.kill().unwrap();
        child.wait().unwrap();
    }
    let status = ended.expect("the command waits for the dead handshake for good");
    assert_eq!(status.code(), Some(1));
    assert_eq!(gate.silent.load(Ordering::SeqCst), 0);
}
