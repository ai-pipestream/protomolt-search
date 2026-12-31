//! Whose split a record on disk is: a shard can have the name of one that was
//! split here before.

use super::super::super::files::{is_absent, leave_mark};
use super::super::super::moves::record_of_move;
use super::super::super::state::{retired_marker, split_dir, write_retired_marker, REMOVED_DIR};
use super::super::restore_fences;
use super::fence::assert_fenced;
use super::open_row::add_document;
use super::reopened::NOWHERE;
use super::restart::{place_of, stored_source, Home, Running};
use super::*;

/// The record of a split of `s0` that stopped behind its fence.
async fn stopped_behind_the_fence(running: &Running) -> SplitState {
    plan_the_children(&running.agent).await;
    let dir = running.agent.split_dir("s0").unwrap();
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
async fn a_later_shard_of_that_name_is_not_closed_or_retired_and_can_be_split() {
    for (later, name) in [(0, "same"), (1, "later")] {
        let dir = directory(&format!("{name}-generation"));
        stored_source(&dir, Home::Placed).await;
        let running = Running::start(&dir, Home::Placed, NOWHERE).await;
        let state = stopped_behind_the_fence(&running).await;
        running.stop().await;
        let place = place_of(&dir, "s0");
        let mut placed = PlacedShard::load(&place).unwrap().unwrap();
        placed.source_generation += later;
        placed.write(&place).unwrap();

        let running = Running::start(&dir, Home::Placed, NOWHERE).await;
        let agent = &running.agent;
        let shard = agent.served("s0").unwrap();
        let is_the_source = later == 0;
        assert_eq!(agent.is_replaced(&shard, &taken(&state)), Ok(is_the_source));
        // Copies of the children that another node made of the same source.
        let mut copies = taken(&state);
        copies.replicas[1].slot_offset += 4 * MEBI;
        assert_eq!(agent.is_replaced(&shard, &copies), Ok(false));
        let (mut action, mut plan) = planned("a", 1);
        action.action_id = 2;
        action.source_generation = later;
        plan.replicas[0].generation = later;
        let next = (action, plan);
        let refused = opened(agent, &next).await.err();
        assert_eq!(refused.is_some(), is_the_source, "{name}: {refused:?}");
        let written = running.write_to_source().await;
        assert_eq!(written.is_err(), is_the_source, "{name}: {written:?}");
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The plane has a child on the ids of this split once it took it. Any other
/// copy has to catch up first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_taken_child_is_ready_before_its_record_says_so() {
    let dir = directory("unmarked-child");
    stored_source(&dir, Home::Placed).await;
    let running = Running::start(&dir, Home::Placed, NOWHERE).await;
    let agent = &running.agent;
    let (_, mut plan) = planned("a", 1);
    for (split_action, slot_offset, ready) in [(1, 0, true), (0, 0, false), (1, MEBI, false)] {
        let unmarked = |placed: &mut PlacedShard| {
            placed.ready = false;
            placed.split_action = split_action;
        };
        agent.update_placed("s0", unmarked).unwrap();
        plan.replicas[0].slot_offset = slot_offset;
        let shard = agent.served("s0").unwrap();
        let reported = agent.replica_state(&shard, &plan).await.unwrap().unwrap();
        assert_eq!(reported.ready, ready, "{split_action} at {slot_offset}");
    }
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// No other plan brings the split to its end, and a source that is a copy now
/// has a primary that takes the writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_stays_closed_only_under_a_plan_that_has_its_split() {
    type Change = fn(&mut ClusterPlan);
    let plans: [(&str, Change, bool); 9] = [
        ("the split", |_| {}, true),
        ("no report yet", |plan| plan.replicas.clear(), true),
        (
            "a copy elsewhere",
            |plan| {
                plan.actions.clear();
                plan.replicas[0].node_id = "b".to_string();
            },
            true,
        ),
        ("no split", |plan| plan.actions.clear(), false),
        (
            "the next split",
            |plan| plan.actions[0].action_id = 2,
            false,
        ),
        (
            "another shard's split",
            |plan| plan.actions[0].shard_id.clear(),
            false,
        ),
        (
            "a copy",
            |plan| plan.replicas[0].role = ShardReplicaRole::Replica as i32,
            true,
        ),
        (
            "a copy, and no split",
            |plan| {
                plan.actions.clear();
                plan.replicas[0].role = ShardReplicaRole::Replica as i32;
            },
            true,
        ),
        (
            "a newer source",
            |plan| plan.replicas[0].generation = 5,
            false,
        ),
    ];
    let dir = directory("which-plan");
    stored_source(&dir, Home::Configuration).await;
    let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
    let node = running.agent.served("s0").unwrap().node;
    for (name, change, closed) in plans {
        stopped_behind_the_fence(&running).await;
        restore_fences(&dir.join("data"), "", "s0", &node);
        let (action, mut plan) = planned("a", 1);
        plan.actions.push(action);
        change(&mut plan);
        running.agent.settle_splits(&plan).await.unwrap();
        assert_eq!(node.ingest_fence().is_some(), closed, "{name}");
    }
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Its split had not come to the point of closing it, so a client that wrote
/// to it before goes on as it does with any other copy.
#[tokio::test]
async fn a_source_that_its_split_has_not_closed_is_not_closed_as_a_copy() {
    let dir = directory("open-copy");
    let agent = agent_with_a_plan(&dir).await;
    let node = agent.served("s0").unwrap().node;
    let (_, mut plan) = planned("a", 1);
    plan.replicas[0].role = ShardReplicaRole::Replica as i32;
    agent.settle_splits(&plan).await.unwrap();
    assert_eq!(node.ingest_fence(), None);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The plane plans the next split of that name under another number.
#[tokio::test]
async fn a_split_that_has_ended_does_not_hold_off_the_next_one() {
    let dir = directory("next-split");
    let agent = agent_with_a_plan(&dir).await;
    let (mut action, plan) = planned("a", 1);
    action.action_id = 2;
    let split_dir = agent.split_dir("s0").unwrap();
    let next = (action, plan);
    let refused = opened(&agent, &next).await.err().unwrap();
    assert!(refused.contains("action 2 cannot start"), "{refused}");
    let ended = SplitState {
        fenced: true,
        completed: true,
        ..SplitState::load(&split_dir).unwrap().unwrap()
    };
    ended.write(&split_dir).unwrap();
    let node = agent.served("s0").unwrap().node;
    restore_fences(&dir.join("data"), "", "s0", &node);
    assert_eq!(node.ingest_fence(), None);
    let started = opened(&agent, &next).await.unwrap();
    assert_eq!((started.state.action_id, started.state.built), (2, false));
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A copy that a later plan places here has nothing to do with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_shard_takes_the_record_of_its_split_along() {
    let dir = directory("dropped");
    stored_source(&dir, Home::Placed).await;
    let running = Running::start(&dir, Home::Placed, NOWHERE).await;
    let state = stopped_behind_the_fence(&running).await;
    let theirs = split_dir(&dir.join("data"), "another", "s0").unwrap();
    state.write(&theirs).unwrap();
    running.agent.drop_placed("s0").await.unwrap();
    assert!(!place_of(&dir, "s0").exists());
    assert!(!running.agent.split_dir("s0").unwrap().exists());
    assert_eq!(SplitState::load(&theirs), Ok(Some(state)));
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Two collections can each have a shard of this name on one node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_records_of_another_collection_close_no_shard() {
    for (collection, closed) in [("", true), ("another", false)] {
        for retired in [true, false] {
            let case = format!("{collection:?}, retired {retired}");
            let dir = directory(&format!("records-{closed}-{retired}"));
            stored_source(&dir, Home::Configuration).await;
            let data = dir.join("data");
            if retired {
                let marker = retired_marker(&data, collection, "s0").unwrap();
                write_retired_marker(&marker, "split by action 7\n").unwrap();
            } else {
                let split = SplitState {
                    shard_id: "s0".to_string(),
                    fenced: true,
                    ..Default::default()
                };
                let place = split_dir(&data, collection, "s0").unwrap();
                split.write(&place).unwrap();
            }
            let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
            let written = running.write_to_source().await;
            assert_eq!(written.is_err(), closed, "{case}: {written:?}");
            let served = running.agent.served("s0").is_some();
            assert_eq!(served, !(closed && retired), "{case}");
            running.stop().await;
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }
}

/// A replica that is behind for good gets a whole image of its primary, at the
/// generation of that one. The split that closed it was one of the rows that
/// are gone, and nothing else would open it once it is the primary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_image_takes_the_fence_of_the_old_one_away() {
    let dir = directory("new-image");
    stored_source(&dir, Home::Placed).await;
    let running = Running::start(&dir, Home::Placed, NOWHERE).await;
    stopped_behind_the_fence(&running).await;
    let agent = &running.agent;
    let node = agent.served("s0").unwrap().node;
    let here = agent.shard_addr("s0").unwrap();
    let (_b, b_addr, _b_server) = copied(dir.join("b"), &here).await;
    let (_, mut plan) = planned("b", 1);
    plan.replicas[0].addr = b_addr;
    plan.replicas[0].generation = 1;
    plan.replicas.push(ShardReplicaState {
        node_id: "a".to_string(),
        role: ShardReplicaRole::Replica as i32,
        generation: 0,
        ..plan.replicas[0].clone()
    });
    agent.settle_splits(&plan).await.unwrap();
    running.assert_source_is_closed("before the image").await;
    // Nobody counts on the copy, so the image goes over it without a word from
    // the plane. There is none here.
    agent.update_placed("s0", |it| it.ready = false).unwrap();
    let copy = PlacementAction {
        shard_id: "s0".to_string(),
        source_node_id: "b".to_string(),
        source_generation: 1,
        target_generation: 1,
        ..Default::default()
    };
    let unreported = agent.execute_copy(&copy, &plan).await.unwrap_err();
    assert!(!unreported.contains("install"), "{unreported}");
    assert_eq!(agent.placed("s0").unwrap().source_generation, 1);
    agent.settle_splits(&plan).await.unwrap();
    assert_eq!(node.ingest_fence(), None);
    for copy in &mut plan.replicas {
        let is_here = copy.node_id == "a";
        copy.role = match is_here {
            true => ShardReplicaRole::Primary as i32,
            false => ShardReplicaRole::Replica as i32,
        };
    }
    // The copy reports before it leads, to a plane that answers now.
    crate::node_agent::takeover_report_tests::with_a_plane(agent);
    agent.settle_moves(&plan).await.unwrap();
    running.write_to_source().await.unwrap();
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A node that stops right after the marker of the source has not written down
/// that the split is over. The marker says so, if it is the one of that split,
/// and when somebody takes it away, a new shard can have the name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marker_ends_the_record_of_its_own_split() {
    let dir = directory("forgotten-name");
    stored_source(&dir, Home::Configuration).await;
    let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
    let state = stopped_behind_the_fence(&running).await;
    running.stop().await;
    let marker = retired_marker(&dir.join("data"), "", "s0").unwrap();
    for (action, free) in [(7, false), (state.action_id, true)] {
        let text = format!("split by action {action} into s0-0 and s0-1\n");
        write_retired_marker(&marker, &text).unwrap();
        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        assert!(running.agent.served("s0").is_none(), "{action}");
        running.stop().await;
        std::fs::remove_file(&marker).unwrap();
        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        let written = running.write_to_source().await;
        assert_eq!(written.is_ok(), free, "{action}: {written:?}");
        running.stop().await;
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A node that stops while it removes placed shards goes on at its next start,
/// and no split or move of theirs is left.
/// One record that it cannot read holds off none of the others.
#[tokio::test]
async fn a_start_ends_the_splits_of_the_shards_that_were_being_removed() {
    let dir = directory("left-removals");
    let agent = agent_with_a_plan(&dir).await;
    let root = agent.root().unwrap();
    let state = SplitState::load(&agent.split_dir("s0").unwrap()).unwrap();
    let state = state.unwrap();
    let mark = |id: &str| record_of_move(&dir.join("data"), "", id).unwrap();
    for id in ["gone", "here-again", "unread"] {
        leave_mark(&mark(id)).unwrap();
        let record = SplitState {
            shard_id: id.to_string(),
            ..state.clone()
        };
        record.write(&agent.split_dir(id).unwrap()).unwrap();
        std::fs::create_dir_all(root.join(REMOVED_DIR).join(id)).unwrap();
    }
    std::fs::create_dir_all(agent.shard_dir("here-again").unwrap()).unwrap();
    let unread = SplitState::path(&agent.split_dir("unread").unwrap());
    std::fs::write(&unread, "not a record").unwrap();
    let is_over = |id: &str| {
        let record = SplitState::load(&agent.split_dir(id).unwrap()).unwrap();
        record.unwrap().completed
    };
    agent.open_placed().await.unwrap();
    assert_eq!((is_over("gone"), is_over("here-again")), (true, false));
    assert!(is_absent(&mark("gone")) && mark("here-again").is_file());
    assert!(root.join(REMOVED_DIR).exists(), "one could not be ended");
    std::fs::remove_file(&unread).unwrap();
    agent.open_placed().await.unwrap();
    assert!(!root.join(REMOVED_DIR).exists());
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The configuration can name a shard as no directory can be named. It is not
/// split, and nothing of a split is looked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_whose_id_names_no_directory_is_served_and_reported() {
    let dir = directory("no-directory");
    let node = NodeServiceImpl::open(shard_config(Some(dir.join("source"))), None).unwrap();
    let configured = ServedShard::configured("cases/0", node.clone(), NOWHERE, None);
    let agent = agent_over(&dir, configured);
    assert_eq!(node.ingest_fence(), None);
    let plan = ClusterPlan::default();
    assert_eq!(agent.settle_splits(&plan).await, Ok(()));
    let shard = agent.served("cases/0").unwrap();
    assert_eq!(agent.is_replaced(&shard, &plan), Ok(false));
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// No child gets what it would take, not even the rest of a row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retired_shard_takes_no_rest_of_a_row() {
    let dir = directory("retired-open-row");
    stored_source(&dir, Home::Configuration).await;
    let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
    // It waits for its vector.
    let document = add_document(&mut running.client().await, ROWS + 1).await;
    document.unwrap();
    let data = dir.join("data");
    let marker = retired_marker(&data, "", "s0").unwrap();
    write_retired_marker(&marker, "split by action 7\n").unwrap();
    let node = running.agent.served("s0").unwrap().node;
    restore_fences(&data, "", "s0", &node);
    assert_fenced(running.write_to_source().await, "the vector");
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}
