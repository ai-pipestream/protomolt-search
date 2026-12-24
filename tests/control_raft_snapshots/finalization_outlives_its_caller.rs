//! A member finishes the image it received whether or not the sender still
//! waits for it. A member that needs longer to check an image than the
//! sender waits for one chunk could otherwise never be seeded.

use super::*;
use pipestream_search::pb::storage::{RaftInstallSnapshotRequest, RaftVote};

/// A member without data, and a registered peer's copy of the image that
/// seeds it.
struct Seeding {
    cluster: Cluster,
    group: SourceAuthorityIdentity,
    vote: RaftVote,
    meta: RaftSnapshotMeta,
    image: Vec<u8>,
    addr: std::net::SocketAddr,
}

impl Seeding {
    async fn new(tag: &str) -> Self {
        let group = kit::identity(kit::SEED);
        let mut cluster = Cluster::bootstrap(tag, &group, &kit::policy(), &kit::limits()).await;
        propose_ok(cluster.leader(), &prepare_command(&group, 1)).await;
        let (image, meta) = raft_kit::snapshot_image(&cluster.leader_dir, cluster.leader()).await;
        cluster.start_member().await;
        let addr = cluster.member().listen_addr().unwrap();
        let vote = raft_kit::current_vote(cluster.leader());
        Self {
            cluster,
            group,
            vote,
            meta,
            image,
            addr,
        }
    }

    fn chunk(&self, offset: usize) -> RaftInstallSnapshotRequest {
        let end = self.image.len().min(offset + raft_kit::CHUNK_BYTES);
        raft_kit::chunk_request(
            &self.group,
            raft_kit::PEER_ID,
            raft_kit::MEMBER_ID,
            &self.vote,
            &self.meta,
            offset,
            &self.image[offset..end],
            end == self.image.len(),
        )
    }

    fn final_chunk(&self) -> RaftInstallSnapshotRequest {
        let offset = (self.image.len() - 1) / raft_kit::CHUNK_BYTES * raft_kit::CHUNK_BYTES;
        assert!(offset > 0, "the final chunk continues a transfer");
        self.chunk(offset)
    }

    /// Send `chunk` on a connection of its own.
    async fn send(&self, chunk: RaftInstallSnapshotRequest) -> Result<(), tonic::Status> {
        let mut peer = raft_kit::peer_client(self.addr, raft_kit::PEER_ID).await;
        let answer = peer.install_snapshot(raft_kit::timed(chunk)).await;
        answer.map(|_| ())
    }

    /// Send the whole image, and go away once its finalization has reached
    /// `gate` and the member has dropped the call.
    async fn send_and_leave(&self, gate: impl std::future::Future<Output = ()>) {
        let last = self.final_chunk();
        for offset in (0..last.offset as usize).step_by(raft_kit::CHUNK_BYTES) {
            self.send(self.chunk(offset)).await.unwrap();
        }
        tokio::select! {
            answer = self.send(last) => panic!("answered before the gate: {answer:?}"),
            () = gate => {}
        }
        self.member().wait_final_snapshot_handler_drops(1).await;
    }

    fn member(&self) -> &RaftHost {
        self.cluster.member()
    }

    async fn assert_installed(self) {
        assert_eq!(
            raft_kit::durable_position(self.member()),
            self.meta.last_log_id.unwrap().index
        );
        assert!(raft_kit::incoming_dirs(self.cluster.member_dir.path()).is_empty());
        assert!(raft_kit::core_running(self.member()));
        self.cluster.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sender_that_leaves_during_verification_finds_the_image_installed() {
    let _serial = serial();
    let seeding = Seeding::new("leaves-verify").await;
    let verify = seeding.member().arm_snapshot_verify_gate();
    seeding.send_and_leave(verify.reached()).await;

    // Starting over adds no second copy to the work under way.
    let again = seeding.send(seeding.chunk(0)).await.unwrap_err();
    assert_eq!(again.code(), Code::Unavailable, "{again}");
    assert!(again.message().contains("still finalizing"), "{again}");
    assert_eq!(
        raft_kit::incoming_dirs(seeding.cluster.member_dir.path()).len(),
        1
    );

    let (retried, ()) = tokio::join!(seeding.send(seeding.final_chunk()), async {
        verify.release();
    });
    retried.expect("the retry waits for the finalization under way");
    seeding.assert_installed().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sender_that_leaves_before_the_core_has_the_image_finds_it_installed() {
    let _serial = serial();
    let seeding = Seeding::new("leaves-handoff").await;
    let handoff = seeding.member().arm_snapshot_handoff_gate();
    seeding.send_and_leave(handoff.reached()).await;
    handoff.release();
    let retried = seeding.send(seeding.final_chunk()).await;
    retried.expect("a verified image reaches the core without its sender");
    seeding.assert_installed().await;
}

/// The supported path, on a member that takes longer to check an image,
/// every time, than the leader waits for the final chunk. `add_learner`
/// succeeds all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_verifies_longer_than_a_chunk_may_take_is_seeded() {
    let _serial = serial();
    let seeding = Seeding::new("slow-verify").await;
    let member = seeding.member();
    let slow_checks = async {
        let mut verify = member.arm_snapshot_verify_gate();
        let mut check = 1;
        loop {
            verify.reached().await;
            let next = member.arm_snapshot_verify_gate();
            member.wait_final_snapshot_handler_drops(check).await;
            verify.release();
            verify = next;
            check += 1;
        }
    };
    tokio::select! {
        () = seeding.cluster.add_member() => {}
        () = slow_checks => unreachable!("every check is slow"),
    }
    assert!(!member.awaiting_snapshot().unwrap());
    assert!(raft_kit::core_running(member));
    seeding.cluster.shutdown().await;
}
