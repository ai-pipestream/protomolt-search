//! Dropped-client permit retention, revoked-access receipt withholding, and CAS.

use super::served::Served;
use super::*;

fn one_in_flight() -> DocumentWriteServiceLimits {
    DocumentWriteServiceLimits {
        max_request_bytes: 64 * 1024,
        max_pending_bytes: 256 * 1024,
        max_in_flight: 1,
    }
}

// A client that drops its call: the worker finishes on its own terms, the
// permits are released only when it returns, and the write is durable.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_drops_its_call_leaves_the_worker_to_finish_under_its_permits() {
    let _serial = serial();
    let config = slow_lease_config();
    let begun = Served::begin_with(
        "hosted-dropped-call",
        &config,
        principals(),
        one_in_flight(),
    );
    let mut served = begun.await;

    // Park the next write inside its transaction, after the staging and
    // before the final check, on a lease that does not age; drop the call
    // while it is parked.
    served.host.arm_lease_clock();
    let gate = served.catalog.arm_precommit_gate();
    let request = served.write_of(b"hosted-dropped", b"dropped-op");
    tokio::select! {
        answer = served.accept(&request) => {
            panic!("the call must be parked when the client drops it: {answer:?}")
        }
        parked = gate.reached() => assert!(parked, "the write went past the gate"),
    }

    // The worker holds the only in-flight permit until it returns.
    let second = served.write_of(b"hosted-second", b"second-op");
    let refused = served.accept(&second).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused}");
    assert!(
        refused
            .message()
            .contains("source execution capacity is full"),
        "{refused}"
    );
    gate.release();

    // The worker commits with no client listening: once its permit is
    // free, the exact retry replays the durable row.
    let deadline = Instant::now() + Duration::from_secs(10);
    let replay = loop {
        match served.accept(&request).await {
            Ok(receipt) => break receipt,
            Err(status) if status.code() == Code::ResourceExhausted => {
                assert!(
                    Instant::now() < deadline,
                    "the permit was never released: {status}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(status) => panic!("the retry failed for another reason: {status}"),
        }
    };
    assert!(
        replay.replayed && replay.durable,
        "the dropped call's write must be durable and replay"
    );
    assert_eq!(replay.version, 1);
    served.end().await;
}

// The transport policy changes under a committed write: the row is durable
// and the receipt is withheld by the transport gate, by name.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_receipt_is_kept_back_when_transport_access_changes_under_a_committed_write() {
    let _serial = serial();
    let transport_policy = Arc::new(PolicyAuthority::new(hosted_policy()).unwrap());
    let config = slow_lease_config();
    let principals = principals_with(Arc::clone(&transport_policy));
    let mut served = Served::begin_with("hosted-receipt-race", &config, principals, limits()).await;

    // Park the write inside its transaction and replace the transport
    // policy without alice while it is parked. The authority policy, which
    // admits the write, is unchanged: the commit goes through, and the
    // transport gate withholds the receipt after the worker returns.
    served.host.arm_lease_clock();
    let gate = served.catalog.arm_precommit_gate();
    let request = served.write_of(b"hosted-withheld", b"withheld-op");
    let mut call = served.accepting(&request);
    tokio::select! {
        ended = &mut call => panic!("the write ended before the gate: {ended:?}"),
        parked = gate.reached() => assert!(parked, "the write went past the gate"),
    }
    let mut without_alice = hosted_policy();
    without_alice.revision = 2;
    without_alice
        .grants
        .retain(|grant| grant.principal != "alice");
    transport_policy.replace(without_alice).unwrap();
    gate.release();
    let withheld = call.await.unwrap().unwrap_err();
    assert_eq!(withheld.code(), Code::PermissionDenied, "{withheld}");
    assert_eq!(
        reasons::reason_of(&withheld),
        Some(reasons::RECEIPT_POLICY_CHANGED),
        "the withheld receipt must name the policy change: {withheld}"
    );

    // Durable regardless: with alice granted again, the exact retry replays.
    let mut restored = hosted_policy();
    restored.revision = 3;
    transport_policy.replace(restored).unwrap();
    let replay = served.accept(&request).await.unwrap();
    assert!(replay.replayed && replay.durable);
    assert_eq!(replay.version, 1);
    served.end().await;
}

// The conditional write over the hosted service (
// "Identity and retry rules"): two writers name the same expected version
// of one key, one wins, the other is ABORTED by name inside the write
// transaction and leaves no version and no operation record, so its
// corrected request is new work. The rule holds through a member that
// does not lead as well.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_version_precondition_is_decided_in_the_write_transaction_and_a_loser_leaves_no_record() {
    let _serial = serial();
    let mut cluster = raft_kit::three_voters("hosted-version-race", &hosted_policy()).await;
    let leader = cluster.leader().await;
    let follower = *cluster
        .nodes()
        .iter()
        .find(|n| **n != leader)
        .expect("three voters");
    let dir = kit::TestDir::new("hosted-version-race-catalog");
    let catalog = Arc::new(bridge_active(&mut cluster, leader, &dir, "hosted-prepare").await);
    let host = take_host(&mut cluster, leader);
    let service = HostedDocumentWriteService::new(
        principals(),
        Arc::clone(&host),
        vec![Arc::clone(&catalog)],
        limits(),
    )
    .unwrap();
    let (mut client, server) = serve(service).await;
    let target = client
        .get_write_target(auth(
            GetDocumentWriteTargetRequest {
                collection: kit::COLLECTION.into(),
            },
            "alice",
        ))
        .await
        .unwrap()
        .into_inner();

    // Two writers, one key, both expecting no prior version: the catalog's
    // writer lock orders them, the first commits version 1, the second is
    // ABORTED by name.
    let first = network_write(target.history_id.clone(), b"raced", b"race-op-one", 0);
    let second = network_write(target.history_id.clone(), b"raced", b"race-op-two", 0);
    let (won, lost) = {
        let mut one = client.clone();
        let mut two = client.clone();
        let (a, b) = tokio::join!(
            one.accept_document(auth(first.clone(), "alice")),
            two.accept_document(auth(second.clone(), "alice"))
        );
        match (a, b) {
            (Ok(receipt), Err(status)) => (receipt.into_inner(), (status, second.clone())),
            (Err(status), Ok(receipt)) => (receipt.into_inner(), (status, first.clone())),
            (Ok(a), Ok(b)) => panic!("both writers won: {a:?} {b:?}"),
            (Err(a), Err(b)) => panic!("neither writer won: {a} {b}"),
        }
    };
    assert_eq!(won.version, 1);
    assert!(won.accepted && won.durable && !won.replayed);
    let (status, loser) = lost;
    assert_eq!(status.code(), Code::Aborted, "{status}");
    assert_eq!(
        reasons::reason_of(&status),
        Some(reasons::OUTCOME_VERSION_MISMATCH),
        "{status}"
    );

    // The loser left no record: its exact retry is not a replay of the
    // rejection but the same precondition failing again, and the corrected
    // request (expecting version 1) is new work at version 2.
    let again = client
        .accept_document(auth(loser.clone(), "alice"))
        .await
        .unwrap_err();
    assert_eq!(again.code(), Code::Aborted, "{again}");
    let mut corrected = loser;
    corrected.document.as_mut().unwrap().expected_version = Some(1);
    let receipt = client
        .accept_document(auth(corrected.clone(), "alice"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipt.version, 2);
    assert!(!receipt.replayed);
    assert_eq!(receipt.accepted_sequence, won.accepted_sequence + 1);
    // Sending the corrected request under the loser's operation id is a
    // different request under a used id: ALREADY_EXISTS, no third version.
    let mut reused = corrected;
    reused.document.as_mut().unwrap().expected_version = Some(2);
    let error = client
        .accept_document(auth(reused, "alice"))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::AlreadyExists, "{error}");

    // The precondition is checked on the follower's own view under a
    // forwarded lease too: version 2 is what it sees.
    drop(client);
    server.shutdown().await;
    return_host(&mut cluster, leader, host);
    let host = take_host(&mut cluster, follower);
    let service = HostedDocumentWriteService::new(
        principals(),
        Arc::clone(&host),
        vec![Arc::clone(&catalog)],
        limits(),
    )
    .unwrap();
    let (mut client, server) = serve(service).await;
    let stale = network_write(target.history_id.clone(), b"raced", b"race-op-three", 1);
    let error = client
        .accept_document(auth(stale, "alice"))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Aborted, "{error}");
    let current = network_write(target.history_id, b"raced", b"race-op-three", 2);
    let receipt = client
        .accept_document(auth(current, "alice"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipt.version, 3);
    assert!(!receipt.replayed);

    drop(client);
    server.shutdown().await;
    return_host(&mut cluster, follower, host);
    cluster.shutdown().await;
}
