//! Publication of the desired routes as the next topology generation.

use std::collections::BTreeMap;

use tonic::Status;

use crate::control_plane::state::{
    StoredNodeState, StoredReplica, StoredRole, StoredRoute, StoredState, StoredTopology,
};
use crate::control_plane::DurableControlPlane;

/// Whether two routes share a part of the hash space or an address. A map with
/// such routes would be refused by the coordinator.
fn clash(one: &StoredRoute, other: &StoredRoute) -> bool {
    let is_beside = one.hash_hi < other.hash_lo || other.hash_hi < one.hash_lo;
    let has = |addr: &str| addr == other.addr || other.replica.as_deref() == Some(addr);
    !is_beside || has(&one.addr) || one.replica.as_deref().is_some_and(has)
}

/// Whether `routes`, in their order, cover the hash space without a hole and
/// without a part that two of them have.
fn is_whole(routes: &[StoredRoute]) -> bool {
    // The start of the next range; none behind the end of the space.
    let mut next = Some(0);
    for route in routes {
        if Some(route.hash_lo) != next {
            return false;
        }
        next = route.hash_hi.checked_add(1);
    }
    next.is_none()
}

impl DurableControlPlane {
    /// A route for each shard, or `None` when they leave out a part of the hash
    /// space. A shard whose primary cannot be reached keeps the route it has:
    /// searches name it as lost, and the routes of the others go on to change.
    fn desired_routes(state: &StoredState) -> Option<Vec<StoredRoute>> {
        let mut by_shard: BTreeMap<&str, Vec<&StoredReplica>> = BTreeMap::new();
        for replica in state.replicas.values() {
            by_shard.entry(&replica.shard_id).or_default().push(replica);
        }
        let mut routes = Vec::new();
        let mut lost = Vec::new();
        for copies in by_shard.values() {
            match Self::route_to_primary(state, copies) {
                Some(route) => routes.push(route),
                None => lost.push(copies),
            }
        }
        for copies in lost {
            let kept = Self::kept_route(state, copies);
            routes.extend(kept.filter(|kept| !routes.iter().any(|route| clash(route, kept))));
        }
        routes.sort_by_key(|route| route.hash_lo);
        is_whole(&routes).then_some(routes)
    }

    /// The route to the primary among `copies` of one shard, ready or closed, if
    /// its node is there. One that is to be emptied still serves what no other node has
    /// taken over, such as the halves of a split that it had begun. The replica is
    /// asked when the primary fails or is slow, so it has to follow that one and have
    /// rows of the same shard.
    fn route_to_primary(state: &StoredState, copies: &[&StoredReplica]) -> Option<StoredRoute> {
        let is_there = |copy: &&&StoredReplica| {
            let node = state.nodes.get(&copy.node_id);
            node.is_some_and(|node| node.state != StoredNodeState::Expired)
        };
        // The route of a closed primary stays: searches go on to its replica.
        let is_routed = |copy: &&&StoredReplica| copy.ready || copy.is_closed_primary();
        let primary = copies
            .iter()
            .filter(is_routed)
            .filter(is_there)
            .find(|copy| copy.role == StoredRole::Primary)?;
        let replica = copies.iter().find(|replica| {
            replica.ready
                && super::old_copies::follows(replica, primary)
                && !Self::is_of_another_shard(state, replica, primary)
                && replica.role == StoredRole::Replica
                && Self::active_node(state, &replica.node_id)
                && replica.generation == primary.generation
                && replica.scoring_fingerprint == primary.scoring_fingerprint
                && replica.analyzes_like(primary)
        });
        Some(StoredRoute {
            addr: primary.addr.clone(),
            replica: replica.map(|replica| replica.addr.clone()),
            hash_lo: primary.hash_lo,
            hash_hi: primary.hash_hi,
            slot_offset: Some(primary.slot_offset),
        })
    }

    /// The published route that leads to one of `copies`.
    fn kept_route(state: &StoredState, copies: &[&StoredReplica]) -> Option<StoredRoute> {
        let mut routes = state.topology.routes.iter();
        let leads = |route: &&StoredRoute| copies.iter().any(|copy| route.leads_to(copy));
        routes.find(leads).cloned()
    }

    /// Publish the desired routes when they are complete and differ from
    /// the current topology; the replaced topology joins the bounded
    /// history. Returns whether the topology changed.
    pub(super) fn publish_routes(&self, state: &mut StoredState) -> Result<bool, Status> {
        let routes = Self::desired_routes(state);
        let topology_changed = routes
            .as_ref()
            .is_some_and(|routes| routes != &state.topology.routes);
        if topology_changed {
            state.history.push(state.topology.clone());
            if state.history.len() > self.policy.history_limit {
                state.history.remove(0);
            }
            state.topology = StoredTopology {
                generation: state
                    .topology
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| Status::failed_precondition("topology generation overflow"))?
                    .max(1),
                routes: routes.expect("topology_changed requires complete routes"),
            };
        }
        Ok(topology_changed)
    }
}
