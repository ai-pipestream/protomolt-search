//! Publication of the desired routes as the next topology generation.

use std::collections::BTreeMap;

use tonic::Status;

use crate::control_plane::state::{
    StoredReplica, StoredRole, StoredRoute, StoredState, StoredTopology,
};
use crate::control_plane::DurableControlPlane;

impl DurableControlPlane {
    fn desired_routes(state: &StoredState) -> Result<Option<Vec<StoredRoute>>, String> {
        let mut by_shard: BTreeMap<&str, Vec<&StoredReplica>> = BTreeMap::new();
        for replica in state.replicas.values() {
            by_shard.entry(&replica.shard_id).or_default().push(replica);
        }
        let mut routes = Vec::new();
        let mut down = Vec::new();
        for (_shard_id, replicas) in by_shard {
            let Some(primary) = replicas
                .iter()
                .copied()
                .find(|replica| replica.role == StoredRole::Primary)
            else {
                continue;
            };
            if !Self::active_node(state, &primary.node_id) {
                down.extend(Self::published_route(state, primary));
                continue;
            }
            if !primary.ready {
                continue;
            }
            let replica = replicas
                .iter()
                .copied()
                .find(|replica| {
                    replica.role == StoredRole::Replica
                        && replica.ready
                        && Self::active_node(state, &replica.node_id)
                        && replica.generation == primary.generation
                        && replica.scoring_fingerprint == primary.scoring_fingerprint
                        && replica.analyzes_like(primary)
                })
                .map(|replica| replica.addr.clone());
            routes.push(StoredRoute {
                addr: primary.addr.clone(),
                replica,
                hash_lo: primary.hash_lo,
                hash_hi: primary.hash_hi,
            });
        }
        // A shard whose primary is down keeps the route it has, so that
        // another shard's promotion is published at once: until it is, the
        // coordinator goes on writing to that shard's old primary. A shard
        // that took its range over (rebuilt under another name) wins.
        let overlaps = |kept: &StoredRoute, live: &StoredRoute| {
            kept.hash_lo <= live.hash_hi && live.hash_lo <= kept.hash_hi
        };
        for kept in down {
            if !routes.iter().any(|live| overlaps(&kept, live)) {
                routes.push(kept);
            }
        }
        routes.sort_by_key(|route| route.hash_lo);
        if !routes.is_empty() {
            // The start of the next range; none behind the end of the space.
            let mut expected = Some(0u64);
            for route in &routes {
                if Some(route.hash_lo) != expected {
                    return Ok(None);
                }
                expected = route.hash_hi.checked_add(1);
            }
            if routes.last().is_some_and(|route| route.hash_hi != u64::MAX) {
                return Ok(None);
            }
        }
        Ok((!routes.is_empty()).then_some(routes))
    }

    /// The route the current topology holds for `primary`'s range at its
    /// address.
    fn published_route(state: &StoredState, primary: &StoredReplica) -> Option<StoredRoute> {
        let held = |route: &&StoredRoute| {
            route.addr == primary.addr
                && (route.hash_lo, route.hash_hi) == (primary.hash_lo, primary.hash_hi)
        };
        state.topology.routes.iter().find(held).cloned()
    }

    /// Publish the desired routes when they are complete and differ from
    /// the current topology; the replaced topology joins the bounded
    /// history. Returns whether the topology changed.
    pub(super) fn publish_routes(&self, state: &mut StoredState) -> Result<bool, Status> {
        let routes = Self::desired_routes(state).map_err(Status::failed_precondition)?;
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
