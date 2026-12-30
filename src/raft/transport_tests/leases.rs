//! Admission leases across a barrier, an open interval, and a
//! forwarded grant.

use super::quorum::revoke_alice;
use super::*;
use std::pin::{pin, Pin};

/// An admission that pauses after its barrier and resumes within the
/// interval is granted, on an interval that began before the pause. The
/// lease ages only as the test moves its clock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grant_paused_after_the_barrier_is_given_within_its_interval() {
    let cluster = three_voters("paused-grant-in-time").await;
    let host = cluster.host(cluster.leader().await);
    let clock = host.arm_lease_clock();
    let ttl = Duration::from_millis(config().admission_lease_ms);
    let gate = host.arm_grant_gate();
    let granted = {
        let mut grant = pin!(host.with_admission("alice", |admission| {
            let lease = admission.lease().unwrap().clone();
            admission
                .authorize("books", AccessAction::Ingest)
                .map(|_| lease)
        }));
        until_gate(grant.as_mut(), gate.reached(), "grant").await;
        clock.advance(ttl / 5);
        gate.release();
        grant.await.unwrap()
    };
    assert_eq!(granted.remaining(), ttl - ttl / 5);
    cluster.shutdown().await;
}

/// The interval of a lease begins before its read barrier, on the leader and on a member
/// that asks the leader. What a member has acknowledged by then says nothing about the time
/// after it, so a barrier that takes the whole interval grants nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interval_that_ends_during_the_barrier_grants_nothing() {
    let cluster = three_voters("barrier-takes-the-interval").await;
    let ttl = Duration::from_millis(config().admission_lease_ms);
    for leads in [true, false] {
        let leader = cluster.leader().await;
        let of_role = [1, 2, 3].into_iter().find(|n| (*n == leader) == leads);
        let host = cluster.host(of_role.unwrap());
        // Nothing is left to apply inside the interval, which would be refused by
        // another name.
        let applied = cluster.host(leader).applied_position().unwrap();
        cluster
            .wait_applied(host.node_id(), applied.unwrap().index)
            .await;
        let clock = host.arm_lease_clock();
        let gate = host.arm_barrier_gate();
        let refused = {
            let mut grant = pin!(host.with_admission("alice", |_| Ok(())));
            until_gate(grant.as_mut(), gate.reached(), "grant").await;
            clock.advance(ttl);
            gate.release();
            grant.await.expect_err("the interval has ended")
        };
        assert_reason(
            &refused,
            Code::FailedPrecondition,
            super::super::reasons::LEASE_INTERVAL_ELAPSED,
        );
    }
    cluster.shutdown().await;
}

/// A pause after the barrier, held while the survivors elect a successor and commit a
/// revocation: resuming grants nothing, because the interval that began
/// before the barrier has elapsed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grant_paused_after_the_barrier_is_refused_once_its_interval_elapsed() {
    let mut cluster = three_voters("paused-grant").await;
    let leader = cluster.leader().await;
    let host = Arc::new(cluster.hosts.remove(&leader).unwrap());
    let gate = host.arm_grant_gate();
    let mut task = {
        let host = Arc::clone(&host);
        tokio::spawn(async move {
            host.with_admission("alice", |admission| {
                admission.authorize("books", AccessAction::Ingest)
            })
            .await
        })
    };
    until_gate(Pin::new(&mut task), gate.reached(), "grant").await;
    let others: Vec<NodeId> = [1, 2, 3].into_iter().filter(|n| *n != leader).collect();
    host.isolate(others.iter().copied());
    for other in &others {
        cluster.host(*other).isolate([leader]);
    }
    let successor = cluster.leader_other_than(leader).await;
    let decision = cluster
        .host(successor)
        .propose_command("bob", &revoke_alice(&cluster.group, cluster.revision))
        .await
        .unwrap();
    assert_eq!(decision.code, 0, "{}", decision.message);
    cluster.revision += 1;
    gate.release();
    let error = task.await.unwrap().unwrap_err();
    assert_reason(
        &error,
        Code::FailedPrecondition,
        super::super::reasons::LEASE_INTERVAL_ELAPSED,
    );
    host.heal();
    for other in &others {
        cluster.host(*other).heal();
    }
    Arc::try_unwrap(host)
        .ok()
        .expect("task finished")
        .shutdown()
        .await
        .unwrap();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_withholds_its_vote_while_an_admission_interval_may_be_open() {
    let cluster = three_voters("vote-hold").await;
    let leader = cluster.leader().await;
    cluster
        .host(leader)
        .with_admission("alice", |admission| {
            admission.authorize("books", AccessAction::Ingest)
        })
        .await
        .unwrap();
    let held_until = Instant::now() + Duration::from_millis(config().election_timeout_max_ms);
    // A registered peer asks the leader for a vote in a higher term with a
    // log at least as long: the pinned library would grant it, the leader
    // withholds it while the interval may be open and stays leader.
    let candidate = if leader == 2 { 3 } else { 2 };
    let mut client = raw_client(
        cluster.host(leader).listen_addr().unwrap(),
        &format!("node-{candidate}"),
    )
    .await
    .unwrap();
    let metrics = cluster.host(leader).metrics().borrow().clone();
    let request = RaftVoteRequest {
        header: Some(header(&cluster.group, candidate, leader)),
        vote: Some(RaftVote {
            term: metrics.current_term + 1,
            node_id: candidate,
            committed: false,
        }),
        last_log_id: metrics
            .last_applied
            .as_ref()
            .map(super::super::types::log_id_to_proto),
    };
    let reply = client
        .vote(timed(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(!reply.vote_granted);
    assert_eq!(reply.vote.unwrap().term, metrics.current_term);
    assert_eq!(
        cluster.host(leader).metrics().borrow().state,
        openraft::ServerState::Leader
    );
    // Past the ceiling the request reaches the library, which answers for
    // itself; the leader's own answer is no longer withheld.
    tokio::time::sleep(
        held_until.saturating_duration_since(Instant::now()) + Duration::from_millis(20),
    )
    .await;
    let reply = client.vote(timed(request)).await.unwrap().into_inner();
    assert!(reply.vote.is_some());
    cluster.shutdown().await;
}

/// A lease the leader forwarded counts toward its hold (I2): the asking
/// member took no lease on the leader itself, and the leader still
/// withholds its vote from a candidate while the forwarded interval may
/// be open, extended from the request's receipt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_withholds_its_vote_for_a_lease_it_forwarded() {
    let cluster = three_voters("vote-hold-forwarded").await;
    let leader = cluster.leader().await;
    assert!(
        !cluster.host(leader).test_application_lease_held(),
        "fixture readiness must not supply the application lease hold being tested"
    );
    let member = if leader == 1 { 2 } else { 1 };
    let candidate = [1, 2, 3]
        .into_iter()
        .find(|n| *n != leader && *n != member)
        .unwrap();
    // The member has applied everything the leader has, so the forwarded
    // grant needs no catch-up inside its interval; the lease then goes
    // through the leader's barrier over GrantLease, and the leader's own
    // hold moves with it.
    let applied = cluster
        .host(leader)
        .applied_position()
        .unwrap()
        .unwrap()
        .index;
    cluster.wait_applied(member, applied).await;
    cluster
        .host(member)
        .with_admission("alice", |admission| {
            admission.authorize("books", AccessAction::Ingest)
        })
        .await
        .unwrap();
    assert_ne!(
        cluster.host(member).metrics().borrow().state,
        openraft::ServerState::Leader,
        "the lease was forwarded, not local"
    );
    let mut client = raw_client(
        cluster.host(leader).listen_addr().unwrap(),
        &format!("node-{candidate}"),
    )
    .await
    .unwrap();
    let metrics = cluster.host(leader).metrics().borrow().clone();
    let request = RaftVoteRequest {
        header: Some(header(&cluster.group, candidate, leader)),
        vote: Some(RaftVote {
            term: metrics.current_term + 1,
            node_id: candidate,
            committed: false,
        }),
        last_log_id: metrics
            .last_applied
            .as_ref()
            .map(super::super::types::log_id_to_proto),
    };
    let reply = client.vote(timed(request)).await.unwrap().into_inner();
    assert!(
        !reply.vote_granted,
        "the vote is withheld for the forwarded lease"
    );
    assert_eq!(reply.vote.unwrap().term, metrics.current_term);
    assert_eq!(
        cluster.host(leader).metrics().borrow().state,
        openraft::ServerState::Leader
    );
    cluster.shutdown().await;
}

/// A lease forwarded from a member that does not lead is anchored on that
/// member's armed lease clock: real time past the interval leaves it
/// fresh, and moving the clock to the deadline refuses it by name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_lease_runs_on_the_followers_armed_clock() {
    let cluster = three_voters("forwarded-lease-clock").await;
    let leader = cluster.leader().await;
    let follower = [1, 2, 3].into_iter().find(|n| *n != leader).unwrap();
    let clock = cluster.host(follower).arm_lease_clock();
    let ttl = Duration::from_millis(config().admission_lease_ms);
    let term = cluster.host(follower).metrics().borrow().current_term;
    let refused = cluster
        .host(follower)
        .with_admission("alice", |admission| {
            std::thread::sleep(ttl + Duration::from_millis(50));
            admission.check_fresh()?;
            clock.advance(ttl);
            Ok(admission.check_fresh().expect_err("fresh at its deadline"))
        })
        .await
        .expect("a forwarded lease on the armed clock outlives real time");
    // The lease was forwarded: the member followed the same leader, in
    // the same term, before and after it.
    let metrics = cluster.host(follower).metrics().borrow().clone();
    assert_eq!(
        (metrics.state, metrics.current_leader, metrics.current_term),
        (openraft::ServerState::Follower, Some(leader), term),
        "the lease was not taken by a follower of {leader}"
    );
    assert_reason(
        &refused,
        Code::FailedPrecondition,
        super::super::reasons::LEASE_INTERVAL_ELAPSED,
    );
    cluster.shutdown().await;
}
