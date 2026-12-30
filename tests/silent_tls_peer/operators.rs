//! The dials of the tools and commands that an operator runs, and of a cutover.

use pipestream_search::coordinator::FleetReadiness;
use pipestream_search::pb::search_service_client::SearchServiceClient;
use pipestream_search::security::ToolClient;
use tokio::io::AsyncReadExt;
use tonic::Code;

use super::*;

#[cfg(feature = "raft")]
#[path = "../common/command.rs"]
mod command;
#[path = "../common/cutover.rs"]
mod cutover;
use cutover::Cutover;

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
    let dir = tempdir("silent-tls-cutover-map");
    let cutover = Cutover::prepared_in(&dir, "https");
    let ended = tokio::time::timeout(LONG, cutover.run(&gate.addr)).await;
    let error = ended.expect("the cutover waits for good").unwrap_err();
    assert!(error.starts_with("freeze topology writes"), "{error}");
    assert_eq!(gate.silent.load(Ordering::SeqCst), 0);
    cutover.has_kept_the_map();
}

/// The command as an operator starts it.
#[cfg(feature = "raft")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_ends() {
    let (gate, _rows) = gated_node("silent-tls-command").await;
    let addr = gate.addr.trim_start_matches("https://");
    let mut args = vec!["raft-status".to_string(), format!("--addr={addr}")];
    args.extend(tls_flags());
    let status = command::status_of(&args, LONG).await;
    let status = status.expect("the command waits for the dead handshake for good");
    assert_eq!(status.code(), Some(1));
    assert_eq!(gate.silent.load(Ordering::SeqCst), 0);
}
