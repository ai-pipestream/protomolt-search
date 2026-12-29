//! One leader for as long as a test needs it, however long the machine stands still.

use std::time::{Duration, Instant};

use super::Voters;

impl Voters {
    /// The leader, which stays the leader until [`Self::leader_other_than`], or until it
    /// is gone and this is asked again: from now on no member stands for election.
    /// Bounded and loud.
    pub async fn leader(&self) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            self.let_stand(false);
            for host in self.hosts.values() {
                let node = host.node_id();
                if host.metrics().borrow().state == openraft::ServerState::Leader
                    && self.nobody_stands_against(node).await
                {
                    return node;
                }
            }
            // An election is still to come, or under way. It needs members that stand.
            self.let_stand(true);
            assert!(Instant::now() < deadline, "no lasting leader within 10 s");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Whether every member has the vote of `leader`. One that stands against it has a
    /// vote of its own, and one that has not voted yet does not know who leads.
    #[cfg(feature = "fault-injection")]
    async fn nobody_stands_against(&self, leader: u64) -> bool {
        let vote = self.hosts[&leader].vote().await.unwrap();
        for host in self.hosts.values() {
            if host.vote().await.unwrap() != vote {
                return false;
            }
        }
        vote.is_committed() && vote.leader_id().voted_for() == Some(leader)
    }

    #[cfg(feature = "fault-injection")]
    fn let_stand(&self, stand: bool) {
        for host in self.hosts.values() {
            host.stands_for_election(stand);
        }
    }

    /// Only a build with fault injection can keep a member from standing.
    #[cfg(not(feature = "fault-injection"))]
    async fn nobody_stands_against(&self, _leader: u64) -> bool {
        true
    }

    #[cfg(not(feature = "fault-injection"))]
    fn let_stand(&self, _stand: bool) {}

    /// Wait until some running host other than `not` believes in a leader
    /// that is not `not`; returns that leader.
    pub async fn leader_other_than(&self, not: u64) -> u64 {
        self.let_stand(true);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            for (id, host) in &self.hosts {
                if *id == not {
                    continue;
                }
                if let Some(leader) = host.believed_leader() {
                    if leader != not
                        && self.hosts[&leader].metrics().borrow().state
                            == openraft::ServerState::Leader
                    {
                        return leader;
                    }
                }
            }
            assert!(Instant::now() < deadline, "no other leader within 10 s");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
