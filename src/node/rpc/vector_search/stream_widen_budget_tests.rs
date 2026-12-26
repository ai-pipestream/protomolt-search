//! The memory paused walks count against: what does not fit takes no room,
//! and the shard services of a process share it.

use super::*;

#[test]
fn walks_that_do_not_fit_take_no_room() {
    let bytes = WalkBytes::new(10);
    assert!(bytes.take(6));
    assert!(!bytes.take(6), "6 more than the 4 left");
    assert!(bytes.take(4), "the refused 6 were not counted");
    assert_eq!(bytes.held.load(AtomicOrdering::Acquire), 10);
    assert!(!bytes.take(1));
    assert!(!bytes.take(usize::MAX));
}

#[test]
fn the_shard_services_of_a_process_share_one_budget() {
    let one = NodeServiceImpl::new(None, NodeConfig::default());
    let two = NodeServiceImpl::new(None, NodeConfig::default());
    assert!(Arc::ptr_eq(
        &one.paused_walks.bytes,
        &two.paused_walks.bytes
    ));
    assert_eq!(one.paused_walks.bytes.most, PAUSED_WALK_BYTES);
    let own = two.with_paused_walk_bytes(1 << 20);
    assert!(!Arc::ptr_eq(
        &one.paused_walks.bytes,
        &own.paused_walks.bytes
    ));
    assert_eq!(own.paused_walks.bytes.most, 1 << 20);
}
