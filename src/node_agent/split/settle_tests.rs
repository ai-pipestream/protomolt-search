//! Whose split a record on disk is: a shard can have the name of one that was
//! split here before.

use super::super::super::state::RetiredShard;
use super::reopened::NOWHERE;
use super::restart::{stored_source, Home, Running};
use super::*;

/// The record of a split of `s0` that stopped behind its fence.
async fn stopped_behind_the_fence(running: &Running) -> SplitState {
    plan_the_children(&running.agent).await;
    let dir = running.agent.split_dir("s0");
    let state = SplitState::load(&dir).unwrap().unwrap();
    let state = SplitState {
        fenced: true,
        ..state
    };
    state.write(&dir).unwrap();
    state
}

/// The plan has both children and the source on this node.
fn taken(state: &SplitState) -> ClusterPlan {
    let (_, mut plan) = planned("a", 1);
    plan.replicas
        .extend(state.children.iter().map(|child| ShardReplicaState {
            shard_id: child.shard_id.clone(),
            node_id: "a".to_string(),
            slot_offset: child.slot_offset,
            ..Default::default()
        }));
    plan
}

/// A merge can give a new shard the name, and the shard that was split is
/// gone. The generation tells the two apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_shard_of_that_name_is_neither_closed_nor_retired() {
    for (later, name) in [(0, "same"), (1, "later")] {
        let dir = directory(&format!("{name}-generation"));
        stored_source(&dir, Home::Placed).await;
        let running = Running::start(&dir, Home::Placed, NOWHERE).await;
        let state = stopped_behind_the_fence(&running).await;
        running.stop().await;
        let place = dir.join("data").join("s0");
        let mut placed = PlacedShard::load(&place).unwrap().unwrap();
        placed.source_generation += later;
        placed.write(&place).unwrap();

        let running = Running::start(&dir, Home::Placed, NOWHERE).await;
        let agent = &running.agent;
        let shard = agent.served("s0").unwrap();
        let is_the_source = later == 0;
        assert_eq!(agent.is_replaced(&shard, &taken(&state)), Ok(is_the_source));
        let written = running.write_to_source().await;
        assert_eq!(written.is_err(), is_the_source, "{name}: {written:?}");
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The plane plans the next split of that name under another number.
#[tokio::test]
async fn a_split_that_has_ended_does_not_hold_off_the_next_one() {
    let dir = directory("next-split");
    let agent = agent_with_a_plan(&dir).await;
    let (mut action, plan) = planned("a", 1);
    action.action_id = 2;
    let split_dir = agent.split_dir("s0");
    let next = (action, plan);
    let refused = opened(&agent, &next).await.err().unwrap();
    assert!(refused.contains("action 2 cannot start"), "{refused}");
    let ended = SplitState {
        completed: true,
        ..SplitState::load(&split_dir).unwrap().unwrap()
    };
    ended.write(&split_dir).unwrap();
    let started = opened(&agent, &next).await.unwrap();
    assert_eq!((started.state.action_id, started.state.built), (2, false));
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A copy that a later plan places here has nothing to do with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_shard_takes_the_record_of_its_split_along() {
    for (collection, stays) in [("", false), ("another", true)] {
        let dir = directory(&format!("dropped-{stays}"));
        stored_source(&dir, Home::Placed).await;
        let running = Running::start(&dir, Home::Placed, NOWHERE).await;
        let state = stopped_behind_the_fence(&running).await;
        let state = SplitState {
            collection: Some(collection.to_string()),
            ..state
        };
        let split_dir = running.agent.split_dir("s0");
        state.write(&split_dir).unwrap();
        running.agent.drop_placed("s0").await.unwrap();
        assert!(!running.agent.shard_dir("s0").exists());
        assert_eq!(split_dir.exists(), stays, "{collection:?}");
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Two collections can have a shard of one name and one data directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_marker_of_another_collection_closes_no_shard() {
    for (collection, closed) in [("", true), ("another", false)] {
        let dir = directory(&format!("marker-{closed}"));
        stored_source(&dir, Home::Configuration).await;
        let split = SplitState {
            action_id: 7,
            shard_id: "s0".to_string(),
            collection: Some(collection.to_string()),
            source_generation: 0,
            target_generation: 1,
            children: Vec::new(),
            built: true,
            live: None,
            fenced: true,
            completed: false,
        };
        let marker = RetiredShard::by(&split);
        marker.write(&dir.join("data"), "s0").unwrap();
        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        let written = running.write_to_source().await;
        assert_eq!(written.is_err(), closed, "{collection:?}: {written:?}");
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
