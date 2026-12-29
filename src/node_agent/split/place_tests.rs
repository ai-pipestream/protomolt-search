//! Whose directory a split finds at the place of a child.

use super::*;

type Change = fn(&mut PlacedShard);

/// The child of another try, on other ids or of another generation, or one
/// that has taken writes already: this split has none of its rows.
#[tokio::test]
async fn a_child_that_this_split_did_not_place_stays_where_it_is() {
    let dir = directory("another-child");
    let agent = agent_with_a_lagging_record(&dir).await;
    let place = agent.shard_dir(CHILDREN[1]).unwrap();
    let ours = PlacedShard::load(&place).unwrap().unwrap();
    let differs: [(&str, Change); 6] = [
        ("generation", |held| held.source_generation += 1),
        ("first id", |held| held.slot_offset += 1),
        ("last id", |held| held.slot_limit = Some(5 * MEBI)),
        ("range", |held| held.hash_lo += 1),
        ("state", |held| held.ready = true),
        ("completion", |held| held.completed_action = 1),
    ];
    for (what, change) in differs {
        let mut held = ours.clone();
        change(&mut held);
        held.write(&place).unwrap();
        let refused = tick(&agent).await.expect_err(what);
        assert!(refused.contains("not of this split"), "{what}: {refused}");
        assert_eq!(PlacedShard::load(&place).unwrap(), Some(held), "{what}");
        assert!(crate::node::segments_root(&place.join("shard")).exists());
        let served = CHILDREN.iter().all(|id| agent.shard_addr(id).is_some());
        assert!(served, "{what}: both are still served");
    }
    ours.write(&place).unwrap();
    assert_goes_on(&agent, "before the record").await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A stop between the two would leave a directory that no split knows as its
/// own. The link looks free and does not take the child, so the move fails.
#[cfg(unix)]
#[tokio::test]
async fn a_child_has_its_record_before_it_takes_its_place() {
    let dir = directory("record-first");
    let agent = agent_with_a_plan(&dir).await;
    let elsewhere = dir.join("elsewhere");
    let place = agent.shard_dir(CHILDREN[0]).unwrap();
    std::fs::create_dir(&elsewhere).unwrap();
    std::fs::create_dir_all(place.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &place).unwrap();
    tick(&agent).await.unwrap_err();
    let placing = agent.split_dir("s0").unwrap().join("build").join("placing");
    let record = PlacedShard::load(&placing.join(CHILDREN[0])).unwrap();
    let record = record.expect("the child waits with its record");
    assert_eq!(record.split_action, 1);
    assert!(
        !record.leads,
        "it follows its source until the cutover opens it"
    );
    let image = placing.join(CHILDREN[0]).join("shard");
    assert!(crate::node::segments_root(&image).exists());
    std::fs::remove_file(&place).unwrap();
    assert_goes_on(&agent, "before the move").await;
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
