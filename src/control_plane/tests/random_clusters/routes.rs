//! Where searches and writes are led.

use super::*;
use crate::pb::PublishedTopologyShard;

impl Cluster {
    /// The published map is one that a coordinator takes, and it leads to every
    /// ready primary on a node that is there.
    pub(super) fn assert_routed(&self) {
        let plan = self.plan();
        if plan.replicas.is_empty() {
            // The first report is still on its way.
            return;
        }
        let mut next = Some(0);
        let mut addrs = BTreeSet::new();
        for route in &plan.topology {
            assert_eq!(Some(route.hash_lo), next, "a gap\n{}", self.told);
            next = route.hash_hi.checked_add(1);
            for addr in [&route.addr, &route.replica] {
                let is_new = addr.is_empty() || addrs.insert(addr);
                assert!(is_new, "two routes lead to {addr}\n{}", self.told);
            }
        }
        assert_eq!(next, None, "a gap at the end\n{}", self.told);
        let is_there = |copy: &&ShardReplicaState| {
            let mut nodes = plan.nodes.iter();
            let node = nodes.find(|node| node.node_id == copy.node_id);
            let is_primary = copy.role() == ShardReplicaRole::Primary;
            copy.ready
                && is_primary
                && node.is_some_and(|node| node.state() != ClusterNodeState::Expired)
        };
        for copy in plan.replicas.iter().filter(is_there) {
            let leads = |route: &PublishedTopologyShard| {
                route.addr == copy.addr
                    && (route.hash_lo, route.hash_hi) == (copy.hash_lo, copy.hash_hi)
            };
            assert!(
                plan.topology.iter().any(leads),
                "no route leads to {} on {}: {:?}\n{}",
                copy.shard_id,
                copy.node_id,
                plan.topology,
                self.told
            );
        }
    }
}
