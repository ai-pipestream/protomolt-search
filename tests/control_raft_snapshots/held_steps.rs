//! What the tests share that hold a transfer of a snapshot at one of its steps.

use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use pipestream_search::pb::storage::raft_transport_client::RaftTransportClient;
use pipestream_search::pb::storage::{RaftInstallSnapshotRequest, RaftVote};
use tonic::transport::Channel;

use super::*;

/// Waits until the member or leader stands at the `gate`, which `call` leads to. Without this
/// a call that ends before it would leave the test waiting for good.
pub async fn until_gate<C: Future<Output: Debug> + Unpin>(
    call: &mut C,
    reached: impl Future<Output = ()>,
    gate: &str,
) {
    tokio::select! {
        outcome = call => panic!("the call ended before the {gate} gate: {outcome:?}"),
        () = in_time(reached, gate) => {}
    }
}

/// Waits for the `gate` of work that has no call to look at.
pub async fn in_time(reached: impl Future<Output = ()>, gate: &str) {
    let waited = tokio::time::timeout(Duration::from_secs(60), reached).await;
    waited.unwrap_or_else(|_| panic!("the {gate} gate was not reached inside 60 s"));
}

/// A cluster whose leader has one owner and a snapshot of it, with that snapshot, and a member
/// that waits for one.
pub async fn member_to_seed(name: &str) -> (Cluster, Vec<u8>, RaftSnapshotMeta) {
    let group = kit::identity(kit::SEED);
    let mut cluster = Cluster::bootstrap(name, &group, &kit::policy(), &kit::limits()).await;
    propose_ok(cluster.leader(), &prepare_command(&group, 1)).await;
    let (image, meta) = raft_kit::snapshot_image(&cluster.leader_dir, cluster.leader()).await;
    cluster.start_member().await;
    (cluster, image, meta)
}

/// The last chunk of `image` as the node `from` sends it to the member.
pub fn last_chunk(
    from: u64,
    vote: &RaftVote,
    meta: &RaftSnapshotMeta,
    image: &[u8],
) -> RaftInstallSnapshotRequest {
    let group = kit::identity(kit::SEED);
    let offset = (image.len() - 1) / raft_kit::CHUNK_BYTES * raft_kit::CHUNK_BYTES;
    let (to, last) = (raft_kit::MEMBER_ID, &image[offset..]);
    raft_kit::chunk_request(&group, from, to, vote, meta, offset, last, true)
}

/// Sends all of `image` but the last chunk, which it returns.
pub async fn send_up_to_the_last_chunk(
    peer: &mut RaftTransportClient<Channel>,
    vote: &RaftVote,
    meta: &RaftSnapshotMeta,
    image: &[u8],
) -> RaftInstallSnapshotRequest {
    let group = kit::identity(kit::SEED);
    let (from, to) = (raft_kit::PEER_ID, raft_kit::MEMBER_ID);
    let last = last_chunk(from, vote, meta, image);
    for offset in (0..last.offset as usize).step_by(raft_kit::CHUNK_BYTES) {
        let chunk = &image[offset..offset + raft_kit::CHUNK_BYTES];
        let chunk = raft_kit::chunk_request(&group, from, to, vote, meta, offset, chunk, false);
        let sent = peer.install_snapshot(raft_kit::timed(chunk)).await;
        sent.unwrap();
    }
    last
}
