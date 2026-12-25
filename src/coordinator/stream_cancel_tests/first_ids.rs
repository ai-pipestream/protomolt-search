//! The first ids a topology states for its shards.

use super::topology::route;
use super::*;

const HALF: u64 = u64::MAX / 2;

/// Two shards that tile the hash space, with the given first ids.
fn halves(first_ids: [Option<u64>; 2]) -> Vec<TopologyRoute> {
    let mut routes = vec![route("a:1", 0, HALF), route("b:1", HALF + 1, u64::MAX)];
    for (route, slot_offset) in routes.iter_mut().zip(first_ids) {
        route.slot_offset = slot_offset;
    }
    routes
}

#[test]
fn two_shards_that_start_at_one_id_are_refused() {
    for first_ids in [[Some(0), Some(7)], [Some(7), None], [None, None]] {
        assert!(build_topology(1, halves(first_ids), None).is_ok());
    }
    let refused = build_topology(1, halves([Some(7), Some(7)]), None).err();
    assert_eq!(
        refused.as_deref(),
        Some(
            "topology shards 0 (a:1) and 1 (b:1) both start at id 7; no two shards hold the same \
             ids"
        )
    );
}

#[test]
fn first_ids_are_stated_for_every_shard_and_before_the_topology_is_live() {
    let coordinator = || CoordinatorServiceImpl::new(vec!["a:1".into(), "b:1".into()]);
    let short = coordinator().with_slot_offsets(vec![Some(0)]).err();
    assert_eq!(
        short.as_deref(),
        Some("topology has 2 shard addresses but 1 first ids")
    );
    let live = coordinator()
        .with_topology_generation(1)
        .with_slot_offsets(vec![Some(0), Some(7)])
        .unwrap()
        .with_hot_topology(vec![Some((0, HALF)), Some((HALF + 1, u64::MAX))])
        .unwrap();
    let stated = |live: &CoordinatorServiceImpl| -> Vec<Option<u64>> {
        let routes = live.current_topology_routes();
        routes.iter().map(|route| route.slot_offset).collect()
    };
    assert_eq!(stated(&live), [Some(0), Some(7)]);
    let late = live.clone().with_slot_offsets(vec![Some(0), Some(9)]);
    let late = late.err().expect("the live topology would not have them");
    assert!(late.contains("the topology is live"), "{late}");

    live.reload_topology(2, halves([Some(0), Some(9)]), None)
        .unwrap();
    assert_eq!(stated(&live), [Some(0), Some(9)]);
    let pinned = live.frozen_over(3, &halves([None, Some(4)]), None);
    assert_eq!(stated(&pinned), [None, Some(4)]);
}

#[test]
fn a_route_agrees_with_one_that_leaves_the_first_id_out_and_with_no_other() {
    let at = |slot_offset| TopologyRoute {
        slot_offset,
        ..route("a:1", 0, HALF)
    };
    for (one, other, agree) in [
        (at(Some(7)), at(Some(7)), true),
        (at(Some(7)), at(None), true),
        (at(None), at(Some(7)), true),
        (at(None), at(None), true),
        (at(Some(7)), at(Some(0)), false),
        (at(None), route("b:1", 0, HALF), false),
        (at(None), route("a:1", 0, HALF - 1), false),
    ] {
        assert_eq!(one.agrees_with(&other), agree, "{one:?} and {other:?}");
        assert_eq!(other.agrees_with(&one), agree, "{other:?} and {one:?}");
    }
}

/// The refused map leaves the freeze with its owner, who can then publish a
/// whole one.
#[tokio::test]
async fn a_published_shard_without_a_first_id_is_refused_and_changes_nothing() {
    let coordinator = CoordinatorServiceImpl::new(vec!["old:1".to_string()])
        .with_topology_generation(4)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let freeze = FreezeTopologyWritesRequest {
        collection: String::new(),
        required_topology_generation: 4,
    };
    let granted = SearchService::freeze_topology_writes(&coordinator, Request::new(freeze))
        .await
        .unwrap();
    let cutover_token = granted.into_inner().cutover_token;
    let publish = |slot_offset| {
        let shard = crate::pb::PublishedTopologyShard {
            addr: "new:1".into(),
            hash_hi: u64::MAX,
            slot_offset,
            ..Default::default()
        };
        Request::new(PublishTopologyRequest {
            cutover_token,
            generation: 5,
            shards: vec![shard],
            ..Default::default()
        })
    };
    let refused = SearchService::publish_topology(&coordinator, publish(None))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    let why = "the published shard new:1 states no slot_offset";
    assert!(refused.message().starts_with(why), "{refused:?}");
    assert_eq!(coordinator.current_topology_generation(), 4);

    SearchService::publish_topology(&coordinator, publish(Some(0)))
        .await
        .unwrap();
    assert_eq!(coordinator.current_topology_generation(), 5);
    let routes = coordinator.current_topology_routes();
    assert_eq!(routes[0].slot_offset, Some(0));
}
