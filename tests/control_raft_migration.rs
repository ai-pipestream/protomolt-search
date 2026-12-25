//! The migration and disaster-recovery exercise of
//! docs/raft-control-design.md, "Implementation sequence and acceptance",
//! step 5, on disposable state: the fleet's own root map is installed as
//! collection control state into a bootstrapped three-voter group, the
//! committed map is what the relay would route on, and the group then loses
//! its leader with a write in flight, serves a member an image with changed
//! bytes and replaces a lost member from a prepared directory, and restarts
//! from cold.
//! Every step prints a timed line so the run is its own evidence
//! (docs/raft-migration-exercise.md).
#![cfg(all(feature = "raft", feature = "tls", feature = "fault-injection"))]

#[path = "control_raft_migration/cold.rs"]
mod cold;
mod control_adversarial;
#[path = "control_raft_migration/inflight.rs"]
mod inflight;
#[path = "control_raft_migration/leader_loss.rs"]
mod leader_loss;
#[path = "control_raft_migration/replace.rs"]
mod replace;
#[path = "control_adversarial/turns.rs"]
mod turns;

use std::sync::Arc;
use std::time::{Duration, Instant};

use control_adversarial::{kit, raft_kit};
use pipestream_search::authorization::{AccessPermit, Authorizer, PolicyAuthority};
use pipestream_search::config::load_shard_map;
use pipestream_search::coordinator::TopologyRoute;
use pipestream_search::document_catalog::{AccessControlledCatalog, ActiveManagedCatalog};
use pipestream_search::pb::storage::control_configuration::Placement;
use pipestream_search::pb::storage::{
    ConfirmSourceOwnerReady, ControlInstallState, ControlRoute, ControlRouteTable,
    PlacementRouteCode, SourceAuthorityIdentity, SourceOwnerCompletion,
};
use pipestream_search::pb::{
    accept_document_request::Mutation, AcceptDocumentRequest, AccessAction, AccessPolicy,
    ProtobufSource,
};
use pipestream_search::relay::MapSource;
use pipestream_search::source_authority::AuthorityMapSource;
use raft_kit::Voters;
use turns::serial;

use cold::restart_from_cold;
use control_adversarial::kit::scratch::scratch_path;
use inflight::{freeze_leases, with_lease, write_through};
use leader_loss::lose_the_leader_with_a_write_in_flight;
use replace::replace_a_lost_member;

const FLEET_MAP: &str = include_str!("fixtures/fleet/root-map-v10.toml");
const WORKFLOW: &[u8] = b"migration-owner";

static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

fn mark(step: &str) {
    let start = START.get_or_init(Instant::now);
    eprintln!("[exercise +{:>7.3}s] {step}", start.elapsed().as_secs_f64());
}

fn policy() -> AccessPolicy {
    let mut policy = kit::policy();
    for grant in &mut policy.grants {
        if grant.principal == "alice" {
            grant.actions.push(AccessAction::Ingest as i32);
        }
    }
    policy
}

fn catalog_write(document_key: &[u8], operation_id: &[u8]) -> AcceptDocumentRequest {
    AcceptDocumentRequest {
        contract_version: 1,
        document_key: document_key.to_vec(),
        operation_id: operation_id.to_vec(),
        expected_version: Some(0),
        mutation: Some(Mutation::Source(ProtobufSource {
            descriptor_set: include_bytes!("fixtures/protobuf-semantics/descriptor.bin").to_vec(),
            message_type: "semantics.Doc".into(),
            payload: vec![8, 7],
        })),
        ..Default::default()
    }
}

fn catalog_fixture(dir: &kit::TestDir) -> (AccessControlledCatalog, Vec<u8>) {
    let authorizer: Arc<dyn Authorizer> = Arc::new(PolicyAuthority::new(policy()).unwrap());
    let admin = AccessPermit::acquire(
        authorizer.clone(),
        "alice",
        kit::COLLECTION,
        AccessAction::Admin,
    )
    .unwrap();
    let ingest =
        AccessPermit::acquire(authorizer, "alice", kit::COLLECTION, AccessAction::Ingest).unwrap();
    let catalog = AccessControlledCatalog::create(
        &dir.path().join("catalog.redb"),
        &pipestream_search::pb::storage::SourceResourceBinding {
            format_version: 1,
            workspace: kit::WORKSPACE.into(),
            collection: kit::COLLECTION.into(),
        },
        &admin,
    )
    .unwrap();
    let receipt = catalog
        .accept(&ingest, &catalog_write(b"document-one", b"accept-one"))
        .unwrap();
    (catalog, receipt.history_id)
}

fn confirm_command(
    authority: &SourceAuthorityIdentity,
    control_revision: u64,
    completion: SourceOwnerCompletion,
) -> pipestream_search::pb::storage::SourceAuthorityCommand {
    kit::source_command(
        authority,
        &kit::owner_key(),
        "confirm-ready",
        control_revision,
        1,
        1,
        pipestream_search::pb::storage::source_authority_command::Action::ConfirmReady(
            ConfirmSourceOwnerReady {
                workflow_id: WORKFLOW.to_vec(),
                completion: Some(completion),
            },
        ),
    )
}

/// Prepare, bind, confirm and activate one managed source on the leader.
async fn bridge_active(
    voters: &mut Voters,
    leader: u64,
    dir: &kit::TestDir,
) -> ActiveManagedCatalog {
    let authority = voters.group.clone();
    let (catalog, history_id) = catalog_fixture(dir);
    let prepare = kit::source_command(
        &authority,
        &kit::owner_key(),
        "prepare-owner",
        voters.revision,
        1,
        0,
        kit::prepare_action_history(WORKFLOW, history_id),
    );
    let decision = voters
        .host(leader)
        .propose_command("alice", &prepare)
        .await
        .unwrap();
    assert_eq!(decision.code, 0, "{}", decision.message);
    voters.revision += 1;
    let preparation = decision.owner.clone().unwrap();
    let store = voters.host(leader).store().unwrap();
    let managed = with_lease(voters.host(leader), |admission| {
        catalog.bind_prepared_owner(admission, &store, &preparation, 1 << 20)
    })
    .await
    .unwrap();
    let verified = managed.completion().unwrap();
    let confirm = confirm_command(&authority, voters.revision, verified.completion().clone());
    let confirmed = voters
        .host(leader)
        .propose_confirm_ready("alice", &confirm, &managed.completion().unwrap())
        .await
        .unwrap();
    assert_eq!(confirmed.code, 0, "{}", confirmed.message);
    voters.revision += 1;
    let activate = kit::source_command(
        &authority,
        &kit::owner_key(),
        "activate-owner",
        voters.revision,
        1,
        1,
        kit::activate_action(WORKFLOW),
    );
    let activated = voters
        .host(leader)
        .propose_command("alice", &activate)
        .await
        .unwrap();
    assert_eq!(activated.code, 0, "{}", activated.message);
    voters.revision += 1;
    with_lease(voters.host(leader), |admission| managed.activate(admission))
        .await
        .unwrap()
}

/// The fleet's root map as a control topology: one route per shard in file
/// order with its placement code, and stable-key hash ranges tiled per
/// leaf, since control routes carry ranges and the fleet's map (slot
/// offsets and codes) carries none.
fn fleet_routes() -> (
    Vec<TopologyRoute>,
    pipestream_search::placement::PlacementTreeConfig,
    u64,
) {
    let map = {
        let path = scratch_path(&format!("root-map-v10-{}.toml", std::process::id()));
        std::fs::write(&path, FLEET_MAP).unwrap();
        load_shard_map(&path).unwrap()
    };
    let tree = map
        .placement
        .clone()
        .expect("the fleet map has a placement tree");
    let mut per_code: std::collections::BTreeMap<u64, Vec<usize>> = Default::default();
    for (index, shard) in map.shards.iter().enumerate() {
        per_code
            .entry(shard.placement.expect("every fleet shard has a code"))
            .or_default()
            .push(index);
    }
    let space = u64::MAX as u128 + 1;
    let mut routes: Vec<Option<TopologyRoute>> = vec![None; map.shards.len()];
    for members in per_code.values() {
        let count = members.len() as u128;
        for (position, index) in members.iter().enumerate() {
            let lo = (position as u128 * space / count) as u64;
            let hi = ((position as u128 + 1) * space / count - 1) as u64;
            let shard = &map.shards[*index];
            routes[*index] = Some(TopologyRoute {
                addr: shard.addr.clone(),
                replica: shard.replica.clone(),
                hash_range: Some((lo, hi)),
                placement: shard.placement.map(|code| code as i64),
                slot_offset: shard.slot_offset,
            });
        }
    }
    (
        routes
            .into_iter()
            .map(|r| r.expect("every route tiled"))
            .collect(),
        tree,
        map.generation,
    )
}

/// The install through the leader, the revision tracker advanced.
async fn install(voters: &mut Voters, leader: u64, state: ControlInstallState) {
    let command = kit::install_command(&voters.group, "install", voters.revision, state);
    let decision = voters
        .host(leader)
        .propose_install("alice", &command)
        .await
        .unwrap();
    assert_eq!(decision.code, 0, "{}", decision.message);
    voters.revision += 1;
}

/// The committed map as the relay's map source would read it on `node`,
/// compared route by route with the fleet's map.
fn assert_fleet_map(voters: &Voters, node: u64, routes: &[TopologyRoute], generation: u64) {
    let source =
        AuthorityMapSource::attach(voters.host(node).store_handle(), "alice", &kit::key()).unwrap();
    let snapshot = source.current();
    assert_eq!(
        snapshot.topology_generation, generation,
        "node {node}: generation"
    );
    assert_eq!(
        snapshot.map.routes.len(),
        routes.len(),
        "node {node}: route count"
    );
    for (index, (got, want)) in snapshot.map.routes.iter().zip(routes).enumerate() {
        assert_eq!(got.addr, want.addr, "node {node}: route {index} address");
        assert_eq!(
            got.placement, want.placement,
            "node {node}: route {index} code"
        );
        assert_eq!(
            got.hash_range, want.hash_range,
            "node {node}: route {index} range"
        );
    }
    let placement = snapshot
        .map
        .placement
        .as_ref()
        .expect("the committed map has the tree");
    assert_eq!(placement.config().nodes.len(), 2, "node {node}: two leaves");
}

/// Step 1: the fleet's map installed through the leader with its
/// placement tree and one code per route, then published on every voter.
async fn install_fleet_map(
    cluster: &mut Voters,
    leader: u64,
    routes: &[TopologyRoute],
    tree: &pipestream_search::placement::PlacementTreeConfig,
    generation: u64,
) {
    let mut configuration = kit::configuration();
    configuration.placement = Some(Placement::Tree(tree.to_proto()));
    configuration.route_codes = routes
        .iter()
        .map(|route| PlacementRouteCode {
            has_placement: true,
            placement: route.placement.unwrap() as u64,
        })
        .collect();
    let control_routes = routes
        .iter()
        .map(|route| {
            let (hash_lo, hash_hi) = route.hash_range.unwrap();
            ControlRoute {
                addr: route.addr.clone(),
                replica: route.replica.clone(),
                hash_lo,
                hash_hi,
            }
        })
        .collect();
    let state = ControlInstallState {
        topology: Some(ControlRouteTable {
            generation,
            routes: control_routes,
        }),
        configuration: Some(configuration),
        ..kit::install_state(0)
    };
    install(cluster, leader, state).await;
    mark("install committed");
    let applied = raft_kit::durable_position(cluster.host(leader));
    for node in cluster.nodes() {
        cluster.wait_applied(node, applied).await;
        assert_fleet_map(cluster, node, routes, generation);
    }
    mark("every voter publishes the fleet map with its tree and codes");
}

/// Every member's leases run on a frozen clock ([`inflight`]), so no step
/// depends on a write finishing inside a real-time lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_fleet_map_installs_into_a_group_that_survives_the_exercise() {
    let _serial = serial();
    mark("start");
    let config = {
        let mut config = raft_kit::host_config();
        config.election_timeout_min_ms = 1_000;
        config.election_timeout_max_ms = 2_000;
        config.admission_lease_ms = 500;
        config
    };
    let lease = Duration::from_millis(config.admission_lease_ms);

    // 1. A group of three, its leases frozen, and the fleet's map.
    let (routes, tree, generation) = fleet_routes();
    assert_eq!(routes.len(), 7, "seven fleet routes");
    let mut cluster = raft_kit::three_voters_with("migration", &policy(), &config).await;
    freeze_leases(&cluster);
    let leader = cluster.leader().await;
    mark(&format!("three voters bootstrapped, leader {leader}"));
    install_fleet_map(&mut cluster, leader, &routes, &tree, generation).await;

    // 2. An owner on the group and a write through the leader and through
    //    a member that does not lead.
    let catalog_dir = kit::TestDir::new("migration-catalog");
    let catalog = bridge_active(&mut cluster, leader, &catalog_dir).await;
    let follower = *cluster.nodes().iter().find(|n| **n != leader).unwrap();
    let request = catalog_write(b"doc-leader", b"op-leader");
    let receipt = write_through(&cluster, leader, &catalog, &request).await;
    assert_eq!(receipt.version, 1);
    let request = catalog_write(b"doc-follower", b"op-follower");
    let receipt = write_through(&cluster, follower, &catalog, &request).await;
    assert_eq!(receipt.accepted_sequence, 3);
    mark("writes admitted on the leader and on a follower under a forwarded lease");

    // 3. The leader is lost with a write parked longer than its lease.
    let catalog = Arc::new(catalog);
    let stall = lease + Duration::from_millis(100);
    let (others, successor) =
        lose_the_leader_with_a_write_in_flight(&mut cluster, leader, &catalog, stall).await;

    // 4. A lost member replaced from a prepared directory.
    let lost = *others.iter().find(|n| **n != successor).unwrap();
    let fresh = replace_a_lost_member(&mut cluster, successor, lost, (&routes, generation)).await;

    // 5. Cold restart. The activated handle keeps the old leader's store
    //    open; it is dropped before the members go down and recovered
    //    afterwards through the function the binary uses at start.
    drop(catalog);
    let catalog_path = catalog_dir.path().join("catalog.redb");
    restart_from_cold(
        &mut cluster,
        (lost, fresh.path()),
        &catalog_path,
        (&routes, generation),
    )
    .await;

    cluster.shutdown().await;
    mark(&format!(
        "done; {} lease attempts retried for want of a timely quorum, {} for a member behind the leader's read position",
        inflight::lease_retries() - inflight::behind_retries(),
        inflight::behind_retries()
    ));
}
