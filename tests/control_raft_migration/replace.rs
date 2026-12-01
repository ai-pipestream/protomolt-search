//! Step 4 of the migration exercise: a lost member is replaced from a
//! prepared directory while the leader's published image has changed
//! bytes.

use std::collections::BTreeSet;
use std::time::Duration;

use pipestream_search::coordinator::TopologyRoute;
use pipestream_search::raft::RaftHost;
use tonic::Code;

use super::control_adversarial::{kit, raft_kit, raft_kit::Voters};
use super::inflight::freeze_leases;
use super::{assert_fleet_map, mark, policy};

/// The first seed is rejected by name, the leader rebuilds, the second
/// seed installs, and the member is a voter again publishing the fleet
/// map. Returns the replacement's directory.
pub async fn replace_a_lost_member(
    cluster: &mut Voters,
    successor: u64,
    lost: u64,
    fleet: (&[TopologyRoute], u64),
) -> kit::TestDir {
    cluster.host(successor).remove_member(lost).await.unwrap();
    cluster.take(lost).shutdown().await.unwrap();
    mark(&format!("member {lost} removed and its process gone"));
    let published = publish_changed_image(cluster, successor).await;
    let fresh = kit::TestDir::new("migration-replacement");
    RaftHost::prepare_member(
        fresh.path(),
        &cluster.group,
        lost,
        &policy(),
        &kit::limits(),
    )
    .unwrap();
    let replacement = RaftHost::start_member(
        fresh.path(),
        &cluster.group,
        lost,
        &cluster.config,
        raft_kit::transport(lost, &cluster.directory, "127.0.0.1:0".parse().unwrap()),
    )
    .await
    .unwrap();
    let addr = replacement.advertised_addr().unwrap().to_string();
    let rejected = tokio::time::timeout(
        Duration::from_secs(20),
        cluster.host(successor).add_learner(lost, &addr),
    )
    .await
    .expect("the leader answers inside 20 s")
    .expect_err("an image with changed bytes was installed");
    assert_eq!(rejected.code(), Code::DataLoss, "{rejected}");
    mark("the changed image is rejected at the replacement by name");
    wait_for_a_newer_image(cluster, successor, Some(published)).await;
    tokio::time::timeout(
        Duration::from_secs(30),
        cluster.host(successor).add_learner(lost, &addr),
    )
    .await
    .expect("the join answers inside 30 s")
    .expect("the replacement is seeded from the fresh image");
    cluster
        .host(successor)
        .promote(BTreeSet::from([lost]))
        .await
        .unwrap();
    cluster.insert(lost, replacement);
    freeze_leases(cluster);
    cluster
        .host(successor)
        .wait(Some(Duration::from_secs(30)))
        .voter_ids(cluster.nodes(), "three voters again")
        .await
        .unwrap();
    let applied = raft_kit::durable_position(cluster.host(successor));
    cluster.wait_applied(lost, applied).await;
    assert_fleet_map(cluster, lost, fleet.0, fleet.1);
    mark(&format!("member {lost} replaced from a prepared directory, seeded from the rebuilt image, a voter again, publishing the fleet map"));
    fresh
}

/// Have the successor publish a fresh image, then change one byte of it
/// on disk. Returns the generation of the changed image.
async fn publish_changed_image(cluster: &Voters, successor: u64) -> u64 {
    let successor_dir = cluster.member_dir(successor);
    let before = cluster
        .host(successor)
        .last_snapshot_build()
        .map(|b| b.generation);
    cluster.host(successor).trigger_snapshot().await.unwrap();
    wait_for_a_newer_image(cluster, successor, before).await;
    let (image, _) = raft_kit::published_pair(&successor_dir).unwrap();
    let published = raft_kit::published_generation(&successor_dir).unwrap();
    let image_path = raft_kit::generation_dir(&successor_dir, published).join("image.redb");
    let mut bytes = std::fs::read(&image_path).unwrap();
    assert_eq!(bytes, image);
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&image_path, &bytes).unwrap();
    published
}

/// Wait until the successor built an image newer than `than` and its
/// published image verifies.
async fn wait_for_a_newer_image(cluster: &Voters, successor: u64, than: Option<u64>) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let host = cluster.host(successor);
            if host.last_snapshot_build().map(|b| b.generation) > than
                && host.verify_published_image().is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the successor published a newer image");
}
