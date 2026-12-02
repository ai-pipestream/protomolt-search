//! Step 5 of the migration exercise: a cold restart of every member.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pipestream_search::config::RaftManagedCatalog;
use pipestream_search::coordinator::TopologyRoute;
use pipestream_search::document_write_service::hosted::recover_catalogs;
use pipestream_search::raft::RaftHost;

use super::control_adversarial::{kit, raft_kit, raft_kit::Voters};
use super::inflight::{freeze_leases, write_through};
use super::{assert_fleet_map, catalog_write, mark};

/// Every member down, every member up on its directory (`replaced` on
/// `replaced_dir`), a leader elected, the map unchanged, the catalog at
/// `catalog_path` recovered and a write admitted through a member that
/// does not lead.
pub async fn restart_from_cold(
    cluster: &mut Voters,
    (replaced, replaced_dir): (u64, &Path),
    catalog_path: &Path,
    fleet: (&[TopologyRoute], u64),
) {
    let mut members: BTreeMap<u64, (std::net::SocketAddr, PathBuf)> = BTreeMap::new();
    for node in cluster.nodes() {
        let dir = if node == replaced {
            replaced_dir.to_path_buf()
        } else {
            cluster.member_dir(node)
        };
        members.insert(node, (cluster.host(node).listen_addr().unwrap(), dir));
    }
    for node in cluster.nodes() {
        cluster.take(node).shutdown().await.unwrap();
    }
    mark("every member down");
    for (node, (addr, dir)) in &members {
        let host = RaftHost::start_member(
            dir,
            &cluster.group,
            *node,
            &cluster.config,
            raft_kit::transport(*node, &cluster.directory, *addr),
        )
        .await
        .unwrap();
        cluster.insert(*node, host);
    }
    freeze_leases(cluster);
    let leader = cluster.leader().await;
    mark(&format!("every member up from cold, leader {leader}"));
    let applied = raft_kit::durable_position(cluster.host(leader));
    for node in cluster.nodes() {
        cluster.wait_applied(node, applied).await;
        assert_fleet_map(cluster, node, fleet.0, fleet.1);
    }
    let any = *cluster.nodes().iter().find(|n| **n != leader).unwrap();
    let recovered = recover_catalogs(
        cluster.host(any),
        "alice",
        &[RaftManagedCatalog {
            collection: kit::COLLECTION.into(),
            path: catalog_path.to_path_buf(),
        }],
    )
    .unwrap();
    let catalog = Arc::clone(&recovered[0]);
    let request = catalog_write(b"doc-after-cold", b"op-after-cold");
    let receipt = write_through(cluster, any, &catalog, &request).await;
    assert_eq!(receipt.accepted_sequence, 5);
    mark(&format!(
        "a write admitted through member {any} after the cold restart"
    ));
}
