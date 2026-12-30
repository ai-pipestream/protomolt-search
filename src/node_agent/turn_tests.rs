//! A node says what is true when its turn to tell the plane comes. It can have
//! begun long before, and what it saw then can be over.

use std::future::Future;

use super::closed::ClosedShard;
use super::gone_tests::two_copies_of;
use super::lifecycle_tests::{agent_over, channel_to, ScriptedPlane};
use super::{NodeAgent, PlacedShard};
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{ClusterPlan, ShardReplicaState};

fn placed() -> PlacedShard {
    PlacedShard {
        shard_id: "s0".into(),
        hash_hi: u64::MAX,
        ..Default::default()
    }
}

/// A node that is about to tell the plane of shard `s0`, and is not on its turn.
struct Told {
    plane: ScriptedPlane,
    agent: NodeAgent,
    plan: ClusterPlan,
}

impl Told {
    async fn new(tag: &str) -> Told {
        let plane = ScriptedPlane::new(0, &[15_000]);
        let channel = channel_to(ClusterControlServer::new(plane.clone()));
        let agent = agent_over(channel, tag);
        agent.register().await.unwrap();
        let plan = two_copies_of(&["s0"]);
        Told { plane, agent, plan }
    }

    async fn serve(&self) {
        self.agent.serve_placed(placed()).await.unwrap();
    }

    /// What the plane hears when the node begins with `telling`, and `change`
    /// happens before its turn comes.
    async fn heard<T>(
        &self,
        telling: impl Future<Output = T>,
        change: impl Future<Output = ()>,
    ) -> Vec<ShardReplicaState> {
        let turn = self.agent.turn().await;
        let changed = async {
            // The other one has come as far as it can by then.
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
            change.await;
            drop(turn);
        };
        tokio::join!(telling, changed);
        self.agent.stop();
        std::fs::remove_dir_all(&self.agent.inner.config.data_dir).unwrap();
        std::mem::take(&mut *self.plane.reported.lock().unwrap())
    }
}

#[tokio::test]
async fn a_shard_closed_before_the_turn_is_reported_as_closed() {
    let it = Told::new("turn-served").await;
    it.serve().await;
    let shard = it.agent.served("s0").unwrap();
    let telling = it.agent.report_shard_with("s0", &it.plan);
    let heard = it.heard(telling, async { it.agent.close(&shard, 7).unwrap() });
    let closed_for: Vec<u64> = heard.await.iter().map(|copy| copy.closed_for).collect();
    assert_eq!(closed_for, [7]);
}

#[tokio::test]
async fn a_shard_opened_before_the_turn_is_not_reported_as_closed() {
    let it = Told::new("turn-closed").await;
    let closed = ClosedShard::for_now("its port is taken".into());
    it.agent.close_shard("s0", closed);
    let telling = it.agent.report_closed(&[], &it.plan);
    let opened = async {
        it.agent.forget_closed("s0");
        it.serve().await;
    };
    assert_eq!(it.heard(telling, opened).await, []);
}

#[tokio::test]
async fn a_copy_made_again_before_the_turn_is_not_reported_as_gone() {
    let it = Told::new("turn-gone").await;
    it.agent.record_removal("s0").unwrap();
    let telling = it.agent.report_gone(&[], &it.plan);
    assert_eq!(it.heard(telling, it.serve()).await, []);
}

/// The node takes another lease before it can say it again, and the shard is not
/// what it was by then.
#[tokio::test]
async fn a_report_that_has_to_be_sent_again_is_made_again() {
    let it = Told::new("turn-again").await;
    it.serve().await;
    let (agent, shard) = (it.agent.clone(), it.agent.served("s0").unwrap());
    let closes = move || agent.close(&shard, 7).unwrap();
    *it.plane.ends_the_lease.lock().unwrap() = Some(Box::new(closes));
    let telling = it.agent.report_shard_with("s0", &it.plan);
    let heard = it.heard(telling, async {}).await;
    let closed_for: Vec<u64> = heard.iter().map(|copy| copy.closed_for).collect();
    assert_eq!(closed_for, [7]);
}

/// There is nothing left to say about a copy that is served by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_opens_before_a_second_report_is_not_reported_as_closed() {
    let it = Told::new("turn-opens").await;
    let closed = ClosedShard::for_now("its port is taken".into());
    it.agent.close_shard("s0", closed);
    let (agent, runtime) = (it.agent.clone(), tokio::runtime::Handle::current());
    let opens = move || {
        agent.forget_closed("s0");
        let shard = placed();
        tokio::task::block_in_place(|| runtime.block_on(agent.serve_placed(shard)).unwrap());
    };
    *it.plane.ends_the_lease.lock().unwrap() = Some(Box::new(opens));
    let telling = it.agent.report_closed(&[], &it.plan);
    assert_eq!(it.heard(telling, async {}).await, []);
}

/// The plane has agreed that the shard opens. A report that waits for its turn
/// meanwhile says that it is open, not that it is still closed.
#[tokio::test]
async fn a_shard_that_opens_is_open_before_the_next_report() {
    let it = Told::new("turn-lifted").await;
    it.serve().await;
    it.agent.takes_writes_for(&["s0"]);
    it.agent.close(&it.agent.served("s0").unwrap(), 7).unwrap();
    let telling = async {
        let opens = it.agent.settle_moves(&it.plan);
        let reports = it.agent.report_shard_with("s0", &it.plan);
        let (opened, reported) = tokio::join!(opens, reports);
        opened.and(reported.map(drop)).unwrap();
    };
    let heard = it.heard(telling, async {}).await;
    let closed_for: Vec<u64> = heard.iter().map(|copy| copy.closed_for).collect();
    assert_eq!(closed_for, [0, 0]);
}
