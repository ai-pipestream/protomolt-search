//! A status call beside a core that goes on.

use super::super::operator_service::member_status;
use super::super::tests::{config, identity, limits, policy, prepare, Directory};
use super::*;

async fn leading_host(dir: &Directory, group: &SourceAuthorityIdentity) -> Arc<RaftHost> {
    let host = RaftHost::bootstrap_single(
        &dir.0,
        group,
        1,
        "https://node-1:19291",
        &policy(),
        &limits(),
        &config(),
    )
    .await;
    Arc::new(host.unwrap())
}

/// A status call reads one part of the host after another, and any of them
/// can make it wait. The core works on meanwhile, as the call holds nothing
/// that the core takes.
#[test]
fn a_status_call_that_waits_does_not_stop_the_core() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = Directory::new("status-call");
    let group = identity(7);
    let host = runtime.block_on(leading_host(&dir, &group));

    // The status reads the last snapshot build after the core's report.
    let build = host.last_build.lock().unwrap();
    let (calling, called) = std::sync::mpsc::channel();
    let asked = Arc::clone(&host);
    let status = std::thread::spawn(move || {
        calling.send(()).unwrap();
        member_status(&asked)
    });
    called.recv().unwrap();
    let writes = async {
        for write in 1..=16 {
            let name = format!("beside-a-status-call-{write}");
            let command = prepare(&group, &name, &name, write);
            let decision = host.propose_command("alice", &command).await.unwrap();
            assert_eq!(decision.code, 0, "{}", decision.message);
        }
    };
    runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(30), writes).await })
        .expect("the core stands still while a status call waits");
    assert!(!status.is_finished());

    drop(build);
    assert!(status.join().unwrap().unwrap().leads);
    let host = Arc::into_inner(host).unwrap();
    runtime.block_on(host.shutdown()).unwrap();
}
