//! A member finishes the image it received whether or not the sender still
//! waits for it. A member that needs longer to check an image than the
//! sender waits for one chunk could otherwise never be seeded.

use super::*;
use pipestream_search::pb::storage::{RaftInstallSnapshotRequest, RaftVote};
use pipestream_search::raft::rejection_log;
use std::time::Duration;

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

    /// Start the member again, logging a step of a finalization every 20 ms.
    /// Between two chunks it would wait no longer either, so the image must
    /// then come in one.
    async fn restart_logging_soon(&mut self) {
        self.cluster.stop_member().await;
        let any_port = "127.0.0.1:0".parse().unwrap();
        let mut transport =
            raft_kit::transport(raft_kit::MEMBER_ID, &self.cluster.directory, any_port);
        transport.limits.snapshot_idle_timeout_ms = 20;
        transport.limits.max_message_bytes = 2 * self.image.len();
        let member = RaftHost::start_member(
            self.cluster.member_dir.path(),
            &self.group,
            raft_kit::MEMBER_ID,
            &raft_kit::host_config(),
            transport,
        )
        .await
        .unwrap();
        self.addr = member.listen_addr().unwrap();
        self.cluster.member = Some(member);
    }

    /// The whole image as one chunk.
    fn only_chunk(&self) -> RaftInstallSnapshotRequest {
        raft_kit::chunk_request(
            &self.group,
            raft_kit::PEER_ID,
            raft_kit::MEMBER_ID,
            &self.vote,
            &self.meta,
            0,
            &self.image,
            true,
        )
    }

    fn incoming(&self) -> usize {
        raft_kit::incoming_dirs(self.cluster.member_dir.path()).len()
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

    /// Send the whole image, each chunk as `change` leaves it.
    async fn send_image(
        &self,
        change: impl Fn(&mut RaftInstallSnapshotRequest),
    ) -> Result<(), tonic::Status> {
        for offset in (0..self.image.len()).step_by(raft_kit::CHUNK_BYTES) {
            let mut chunk = self.chunk(offset);
            change(&mut chunk);
            self.send(chunk).await?;
        }
        Ok(())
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

/// The next line this process logs that contains `text`.
async fn logged(text: &str) {
    let line = async {
        while !rejection_log::take().iter().any(|line| line.contains(text)) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(60), line).await;
    waited.unwrap_or_else(|_| panic!("never logged: {text}"));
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
    assert_eq!(seeding.incoming(), 1);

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

/// A sender that missed the answer begins an installed snapshot again. Its
/// content was checked then, and checking it again could outlast the sender
/// again, without end. Bytes that match the digest in the snapshot's id are
/// those already checked; other bytes are refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_copy_of_an_installed_image_is_answered_after_its_digest() {
    let _serial = serial();
    let seeding = Seeding::new("second-copy").await;
    seeding.send_image(|_| {}).await.unwrap();
    let held = seeding.member().arm_snapshot_verify_gate();
    let second = seeding.send_image(|_| {}).await;
    second.expect("its content is not checked again");

    for changed_chunk in [0, seeding.final_chunk().offset] {
        let changed = seeding.send_image(|chunk| {
            if chunk.offset == changed_chunk {
                chunk.data[0] ^= 1;
            }
        });
        let refused = changed.await.expect_err("one byte differs");
        assert_eq!(refused.code(), Code::DataLoss, "{refused}");
        assert!(refused.message().contains("digest differs"), "{refused}");
    }

    // The same bytes under other metadata: what they hold is compared with
    // it.
    held.release();
    let other_membership = seeding.send_image(|chunk| {
        let meta = chunk.meta.as_mut().unwrap();
        meta.membership.as_mut().unwrap().log_id = None;
    });
    let refused = other_membership
        .await
        .expect_err("the image holds another membership");
    assert!(refused.message().contains("membership"), "{refused}");
    seeding.assert_installed().await;
}

/// A check that nobody waits for does not hold up a shutdown, and what it
/// finds afterwards reaches neither the member that stopped nor the one
/// started in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_stops_and_starts_again_during_verification() {
    let _serial = serial();
    let mut seeding = Seeding::new("restarts-verify").await;
    let verify = seeding.member().arm_snapshot_verify_gate();
    seeding.send_and_leave(verify.reached()).await;

    let member = seeding.cluster.member.take().unwrap();
    member
        .shutdown()
        .await
        .expect("the check is not waited for");
    assert_eq!(seeding.incoming(), 1, "the check still has its image");

    seeding.cluster.start_member().await;
    assert!(seeding.member().awaiting_snapshot().unwrap());
    assert_eq!(seeding.incoming(), 0, "the unfinished image is removed");
    rejection_log::take();
    verify.release();
    logged("was received but not installed").await;
    assert!(seeding.member().awaiting_snapshot().unwrap());

    let pushed = seeding.cluster.push(&seeding.meta, &seeding.image).await;
    pushed.expect("the image is sent again from its start");
    seeding.assert_installed().await;
}

/// Neither step has a limit, so one that never ends must be readable in the
/// member's log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_logs_the_step_a_finalization_is_at() {
    let _serial = serial();
    let mut seeding = Seeding::new("logs-steps").await;
    seeding.restart_logging_soon().await;
    let verify = seeding.member().arm_snapshot_verify_gate();
    let install = seeding.member().arm_snapshot_install_gate();
    let held = async {
        in_time(verify.reached(), "verify").await;
        logged("still being checked").await;
        verify.release();
        in_time(install.reached(), "install").await;
        logged("still waiting for the Raft core to install it").await;
        install.release();
    };
    let (sent, ()) = tokio::join!(seeding.send(seeding.only_chunk()), held);
    sent.expect("a step that takes long is not ended");
    seeding.assert_installed().await;
}
