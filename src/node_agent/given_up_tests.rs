//! A copy that an operator gave up (give-up-copy), as its node tells the plane.

use super::give_up_copy;
use super::gone_tests::two_copies_of;
use super::lifecycle_tests::{agent_over, channel_to, ScriptedPlane};
use super::NodeAgent;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{ClusterPlan, ReplacedShard, ShardReplicaRole, ShardReplicaState};

/// A registered agent of node `a` over a scripted plane, and a round: the plane
/// answers with `plan`, and the round returns what the node reported.
async fn agent(tag: &str) -> (NodeAgent, ScriptedPlane) {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let agent = agent_over(channel_to(ClusterControlServer::new(plane.clone())), tag);
    agent.register().await.unwrap();
    (agent, plane)
}

async fn round(
    agent: &NodeAgent,
    plane: &ScriptedPlane,
    plan: &ClusterPlan,
) -> Vec<ShardReplicaState> {
    *plane.plans.lock().unwrap() = vec![plan.clone()].into();
    assert_eq!(agent.report_all().await, Ok(0));
    std::mem::take(&mut *plane.reported.lock().unwrap())
}

/// What the agent of `a` reports of its copy once that is gone.
fn gone(plan: &ClusterPlan, given_up: bool) -> ShardReplicaState {
    ShardReplicaState {
        ready: false,
        removed: true,
        given_up,
        role: ShardReplicaRole::Replica as i32,
        ..plan.replicas[0].clone()
    }
}

/// The node's own removal says nothing of a give-up; an operator's does.
#[tokio::test]
async fn only_an_operator_gives_a_copy_up() {
    for by_operator in [false, true] {
        let (agent, plane) = agent(&format!("given-up-{by_operator}")).await;
        let data_dir = agent.inner.config.data_dir.clone();
        match by_operator {
            true => give_up_copy(&data_dir, "", "s0").unwrap(),
            false => agent.record_removal("s0").unwrap(),
        }
        let plan = two_copies_of(&["s0"]);
        assert_eq!(
            round(&agent, &plane, &plan).await,
            [gone(&plan, by_operator)]
        );
        std::fs::remove_dir_all(&data_dir).unwrap();
    }
}

/// Nobody else has the rows, so the copy would stay as a closed one if its node had
/// removed it. The operator has decided, and the plane hears of nothing else.
#[tokio::test]
async fn the_only_copy_is_given_up_and_not_closed() {
    let (agent, plane) = agent("given-up-the-only-one").await;
    let data_dir = agent.inner.config.data_dir.clone();
    let mut plan = two_copies_of(&["s0"]);
    plan.replicas.truncate(1);
    agent.record_removal("s0").unwrap();
    let kept = round(&agent, &plane, &plan).await;
    let [kept] = kept.as_slice() else {
        panic!("{kept:?}");
    };
    assert!(!kept.closed.is_empty() && !kept.removed, "{kept:?}");
    give_up_copy(&data_dir, "", "s0").unwrap();
    assert_eq!(round(&agent, &plane, &plan).await, [gone(&plan, true)]);
    std::fs::remove_dir_all(&data_dir).unwrap();
}

/// The plane has heard of the removal already, but not of the give-up, which
/// came after: the node tells it, although the copy is neither ready nor closed.
#[tokio::test]
async fn a_give_up_after_the_removal_was_reported_is_reported() {
    let (agent, plane) = agent("given-up-later").await;
    let data_dir = agent.inner.config.data_dir.clone();
    agent.record_removal("s0").unwrap();
    let mut plan = two_copies_of(&["s0"]);
    plan.replicas[0] = gone(&plan, false);
    assert_eq!(round(&agent, &plane, &plan).await, [], "the plane has it");
    give_up_copy(&data_dir, "", "s0").unwrap();
    let given_up = gone(&plan, true);
    assert_eq!(
        round(&agent, &plane, &plan).await,
        std::slice::from_ref(&given_up)
    );
    plan.replicas[0] = given_up;
    assert_eq!(round(&agent, &plane, &plan).await, [], "the plane has it");
    std::fs::remove_dir_all(&data_dir).unwrap();
}

/// A start writes the removal record again; the give-up mark is apart from it
/// and stays. A new placement, or the plane without a record of the copy,
/// clears both.
#[tokio::test]
async fn the_give_up_mark_stays_over_a_start_and_goes_with_the_removal() {
    let (agent, _plane) = agent("given-up-mark").await;
    let data_dir = agent.inner.config.data_dir.clone();
    give_up_copy(&data_dir, "", "s0").unwrap();
    agent.record_removal("s0").unwrap();
    assert!(agent.is_given_up("s0") && agent.removal("s0").unwrap().is_file());
    agent.forget_removal("s0").unwrap();
    assert!(!agent.is_given_up("s0") && !agent.removal("s0").unwrap().exists());
    std::fs::remove_dir_all(&data_dir).unwrap();
}

/// A split has replaced the shard, and the plane still names the copy here as one that
/// it keeps, with rows of another shard. An operator's give-up is the only thing that
/// ends that, so the node tells it once, and nothing of a removal of its own.
#[tokio::test]
async fn a_leftover_that_is_given_up_is_reported() {
    for by_operator in [false, true] {
        let (agent, plane) = agent(&format!("given-up-leftover-{by_operator}")).await;
        let data_dir = agent.inner.config.data_dir.clone();
        match by_operator {
            true => give_up_copy(&data_dir, "", "s0").unwrap(),
            false => agent.record_removal("s0").unwrap(),
        }
        let plan = ClusterPlan {
            replaced_shards: vec![ReplacedShard {
                shard_id: "s0".into(),
                generation: 3,
                hash_hi: 9,
                ..Default::default()
            }],
            ..Default::default()
        };
        let said = round(&agent, &plane, &plan).await;
        let said: Vec<_> = said
            .iter()
            .map(|it| (it.shard_id.as_str(), it.generation, it.hash_hi, it.given_up))
            .collect();
        let expected = by_operator.then_some(("s0", 3, 9, true));
        assert_eq!(said, Vec::from_iter(expected));
        assert!(!agent.removal("s0").unwrap().exists());
        std::fs::remove_dir_all(&data_dir).unwrap();
    }
}

/// The plane has the copy as not ready, as while its word index is built: the
/// give-up is reported all the same.
#[tokio::test]
async fn a_give_up_of_a_copy_that_was_not_ready_is_reported() {
    let (agent, plane) = agent("given-up-not-ready").await;
    let data_dir = agent.inner.config.data_dir.clone();
    let mut plan = two_copies_of(&["s0"]);
    plan.replicas[0].ready = false;
    give_up_copy(&data_dir, "", "s0").unwrap();
    assert_eq!(round(&agent, &plane, &plan).await, [gone(&plan, true)]);
    std::fs::remove_dir_all(&data_dir).unwrap();
}
