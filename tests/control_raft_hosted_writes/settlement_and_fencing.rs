//! Post-lease durable write settlement, retry convergence, and revoked-actor fencing.

use super::served::Served;
use super::*;

// Write outcomes over the hosted service ("Write
// outcomes"): a write whose commit returns after its lease lapsed is
// settled under a fresh lease on the same call; one the leader cannot
// settle is named unconfirmed and settled by the exact retry; one whose
// actor lost the right meanwhile is fenced by name, and stays fenced.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_durable_after_its_lease_lapsed_is_settled_under_a_fresh_lease() {
    let _serial = serial();
    let config = slow_lease_config();
    let lease = Duration::from_millis(config.admission_lease_ms);
    let mut cluster =
        raft_kit::three_voters_with("hosted-lapsed-settled", &hosted_policy(), &config).await;
    let leader = cluster.leader().await;
    let dir = kit::TestDir::new("hosted-lapsed-settled-catalog");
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

    // The commit returns after the lease lapsed; the same call takes a
    // fresh lease, finds the right current and answers accepted.
    catalog.arm_postcommit_pause(lease + Duration::from_millis(200));
    let request = network_write(target.history_id.clone(), b"hosted-lapsed", b"lapsed-op", 0);
    let started = Instant::now();
    let receipt = client
        .accept_document(auth(request.clone(), "alice"))
        .await
        .unwrap()
        .into_inner();
    assert!(
        started.elapsed() > lease,
        "the pause must outlast the lease"
    );
    assert!(receipt.accepted && receipt.durable && !receipt.replayed);
    assert_eq!(receipt.version, 1);
    assert_eq!(receipt.write_epoch, catalog.activation().write_epoch);

    // The retry replays the settled decision; the history shows the row
    // under its epoch, not fenced.
    let replay = client
        .accept_document(auth(request, "alice"))
        .await
        .unwrap()
        .into_inner();
    assert!(replay.replayed && replay.accepted);
    assert_eq!(replay.accepted_sequence, receipt.accepted_sequence);
    let history = host
        .with_admission("alice", |admission| {
            catalog.read_accepted(admission, &history_request(target.history_id.clone()))
        })
        .await
        .unwrap();
    let row = history
        .documents
        .iter()
        .find(|d| d.accepted_sequence == receipt.accepted_sequence)
        .expect("the row is in the history");
    assert!(!row.fenced);
    assert_eq!(row.write_epoch, receipt.write_epoch);

    drop(client);
    server.shutdown().await;
    return_host(&mut cluster, leader, host);
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unconfirmed_write_the_leader_cannot_settle_is_settled_by_the_retry() {
    let _serial = serial();
    let config = slow_lease_config();
    let lease = Duration::from_millis(config.admission_lease_ms);
    let election_max = Duration::from_millis(config.election_timeout_max_ms);
    let mut served = Served::begin("hosted-unconfirmed", &config).await;

    // The commit returns after the lease lapsed while every link is cut:
    // no fresh lease can be had, and the call names the durable row as
    // unconfirmed instead of guessing.
    served.catalog.arm_postcommit_pause(lease * 3);
    let request = served.write_of(b"hosted-unconfirmed", b"unconfirmed-op");
    let call = served.accepting(&request);
    served.first_write_is_durable().await;
    served.host.isolate(served.others.iter().copied());
    for other in &served.others {
        let mut rest = served.cluster.nodes();
        rest.retain(|node| node != other);
        served.cluster.host(*other).isolate(rest);
    }
    let started = Instant::now();
    is_unconfirmed(&call.await.unwrap().unwrap_err());
    assert!(
        started.elapsed() < lease * 3 + election_max + lease,
        "the answer arrives within the pause plus the read bound: {:?}",
        started.elapsed()
    );

    // Healed, the member with the catalog leads again and the exact retry
    // settles the record: accepted, replayed, the same row.
    served.heal();
    lead_again(&served.cluster, &served.host, &served.others).await;
    let replay = served.accept(&request).await.unwrap();
    assert!(
        replay.replayed && replay.accepted && replay.durable,
        "{replay:?}"
    );
    assert_eq!(replay.version, 1);
    assert_eq!(served.accept(&request).await.unwrap(), replay);
    served.end().await;
}

/// The call named its row as durable and unconfirmed.
fn is_unconfirmed(error: &tonic::Status) {
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    let reason = reasons::reason_of(error);
    assert_eq!(reason, Some(reasons::OUTCOME_UNCONFIRMED), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unconfirmed_write_whose_actor_was_revoked_meanwhile_is_fenced() {
    let _serial = serial();
    let config = slow_lease_config();
    let lease = Duration::from_millis(config.admission_lease_ms);
    let mut served = Served::begin("hosted-fenced", &config).await;

    // The commit returns after the lease lapsed with the leader cut off;
    // meanwhile the survivors elect and revoke alice.
    served.catalog.arm_postcommit_pause(lease * 8);
    let request = served.write_of(b"hosted-fenced", b"fenced-op");
    let call = served.accepting(&request);
    served.first_write_is_durable().await;
    served.cut_the_leader_off();
    let revoked_at = revoke_alice(&mut served).await;
    is_unconfirmed(&call.await.unwrap().unwrap_err());

    // Healed, the old leader applies the revocation and leads again; the
    // retry settles the record and the decision is the fence, at the
    // revision the old leader has applied.
    served.heal();
    let applied = served.host.wait(Some(Duration::from_secs(30)));
    applied
        .applied_index_at_least(Some(revoked_at), "applied")
        .await
        .unwrap();
    lead_again(&served.cluster, &served.host, &served.others).await;
    let fenced = served.accept(&request).await.unwrap_err();
    assert_eq!(fenced.code(), Code::FailedPrecondition, "{fenced}");
    let revision = *served.host.store().unwrap().subscribe_applied().borrow();
    assert!(
        fenced.message().contains(&format!(
            "version 1 at sequence 2 became durable after its admission lapsed and its right was gone at control revision {revision}"
        )),
        "{fenced}"
    );
    assert_eq!(
        reasons::reason_of(&fenced),
        Some(reasons::OUTCOME_FENCED),
        "{fenced}"
    );
    assert!(
        fenced.message().contains("fenced under write epoch 1"),
        "{fenced}"
    );

    // The fence is final: granted again, alice's retry replays it, and the
    // history shows the row marked at that revision. Her next write of
    // another key is new work at the next sequence.
    grant_alice_again(&mut served).await;
    let again = served.accept(&request).await.unwrap_err();
    assert_eq!(again.code(), Code::FailedPrecondition, "{again}");
    assert_eq!(again.message(), fenced.message());
    let history = served.history().await;
    let mut rows = history.documents.iter();
    let row = rows
        .find(|row| row.accepted_sequence == 2)
        .expect("the fenced row stays in the history");
    assert!(row.fenced);
    assert_eq!(row.fenced_at_revision, revision);
    assert_eq!(row.write_epoch, 1);
    let next = served.write_of(b"hosted-after-fence", b"after-fence-op");
    let next = served.accept(&next).await.unwrap();
    assert!(next.accepted && !next.replayed);
    assert_eq!(next.accepted_sequence, 3);
    served.end().await;
}

/// The members without the leader elect one of them and take alice's rights away.
/// Returns the index of that decision.
async fn revoke_alice(served: &mut Served) -> u64 {
    let successor = served.cluster.leader_other_than(served.leader).await;
    let (key, action) = (kit::key(), revoke_alice_action());
    let revoked = served
        .cluster
        .propose(successor, "bob", "revoke-alice", &key, action);
    revoked.await;
    let applied = served.cluster.host(successor).applied_position();
    applied.unwrap().unwrap().index
}

async fn grant_alice_again(served: &mut Served) {
    let mut alice = kit::grant("alice", kit::COLLECTION);
    alice.actions.push(AccessAction::Ingest as i32);
    let regrant = kit::source_command(
        &served.cluster.group,
        &kit::key(),
        "grant-alice-again",
        served.cluster.revision,
        2,
        0,
        kit::replace_grants_action(vec![kit::grant("bob", kit::COLLECTION), alice]),
    );
    let decision = served.host.propose_command("bob", &regrant).await.unwrap();
    assert_eq!(decision.code, 0, "{}", decision.message);
    served.cluster.revision += 1;
}
