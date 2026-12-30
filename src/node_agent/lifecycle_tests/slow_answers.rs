//! The plane answers late or never.

use super::*;

/// Longer than any test runs.
const NEVER: Duration = Duration::from_secs(86_400);

/// The plane counts a lease from when it takes the call, so the node must not count it
/// from when it hears the answer.
#[tokio::test]
async fn a_lease_begins_when_the_node_asked_for_it() {
    const TAKES: Duration = Duration::from_millis(500);
    let mut plane = ScriptedPlane::new(0, &[60_000]);
    (plane.register_after, plane.answer_after) = (TAKES, TAKES);
    let agent = agent_over(channel_to(ClusterControlServer::new(plane)), "asked-at");
    let left = Duration::from_secs(60) - TAKES;
    agent.register().await.unwrap();
    assert!(agent.inner.grants.ends_within(left), "registered");
    agent.renew().await.unwrap();
    assert!(agent.inner.grants.ends_within(left), "renewed");
    remove_data_dir(&agent);
}

/// The network drops what the node sends. There is time for more tries before the lease
/// ends.
#[tokio::test(start_paused = true)]
async fn a_renewal_that_hangs_is_given_up_in_time() {
    let mut plane = ScriptedPlane::new(0, &[15_000]);
    plane.answer_after = NEVER;
    let agent = agent_over(channel_to(ClusterControlServer::new(plane)), "hangs");
    agent.register().await.unwrap();
    let asked = Instant::now();
    agent.renew().await.unwrap_err();
    assert_eq!(asked.elapsed(), Duration::from_secs(5));
    // The next try does not wait on the same connection.
    assert!(agent.inner.control.lock().unwrap().is_none());
    remove_data_dir(&agent);
}

/// A node that starts has no lease to go by, and asks again all the same.
#[tokio::test(start_paused = true)]
async fn a_first_registration_that_hangs_is_given_up() {
    let mut plane = ScriptedPlane::new(0, &[15_000]);
    plane.register_after = NEVER;
    let agent = agent_over(channel_to(ClusterControlServer::new(plane)), "hangs-first");
    let keepalive = agent.inner.config.keepalive;
    let asked = Instant::now();
    agent.register().await.unwrap_err();
    assert_eq!(asked.elapsed(), keepalive.interval + keepalive.timeout);
    remove_data_dir(&agent);
}

/// The plane has the request of the starting node, and its machine is gone before it
/// answers. That one call takes long or never ends, and the node renews its lease
/// beside it.
#[tokio::test(start_paused = true)]
async fn the_lease_is_renewed_while_the_first_plan_does_not_come() {
    for plan_after in [Duration::ZERO, Duration::from_secs(12), NEVER] {
        let plane = ScriptedPlane {
            plan_after,
            ..ScriptedPlane::new(0, &[15_000])
        };
        let agent = agent_over(
            channel_to(ClusterControlServer::new(plane.clone())),
            "no-plan",
        );
        let started = Instant::now();
        let (_stop, shutdown) = watch::channel(false);
        let loops = agent.start(shutdown).unwrap();
        tokio::time::sleep(Duration::from_secs(3_601)).await;
        loops.iter().for_each(|it| it.abort());
        let renewed_at = plane.renewed_at.lock().unwrap();
        let seen = renewed_at.iter();
        let seen: Vec<u128> = seen.map(|at| (*at - started).as_millis()).collect();
        assert_eq!(seen, every(5_000, 720), "{plan_after:?}");
        remove_data_dir(&agent);
    }
}

/// The machine of the plane is gone, and nobody says so: the connection is there, and
/// nothing comes back on it. Without a ping, a report would wait for good.
#[tokio::test]
async fn a_call_ends_when_the_machine_of_the_plane_is_gone() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let agent = agent_over(
        channel_to(ClusterControlServer::new(ScriptedPlane::new(0, &[60_000]))),
        "gone",
    );
    let lease = agent.register().await.unwrap();
    let mut config = agent.inner.config.clone();
    config.control_addr = format!("http://{}", silent.local_addr().unwrap());
    config.keepalive = crate::http2::Keepalive::from_millis(50, 50);
    let agent = NodeAgent::new(config, Vec::new());
    *agent.inner.lease.lock().unwrap() = Some(lease);
    let _connection = async { silent.accept().await.unwrap() };
    let mut turn = agent.turn().await;
    let copy = || async { Ok(Some(ShardReplicaState::default())) };
    let report = agent.send_report(&mut turn, copy);
    let call = tokio::time::timeout(Duration::from_secs(60), report);
    let (_connection, reported) = tokio::join!(_connection, call);
    reported.expect("the call goes on").unwrap_err();
    drop(turn);
    remove_data_dir(&agent);
}
