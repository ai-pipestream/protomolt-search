//! Node membership: registration, lease renewal, drain, and shard reports.

use tonic::Status;

use crate::pb::{
    DrainNodeRequest, NodeLease, RegisterNodeRequest, RenewNodeLeaseRequest, ReportShardRequest,
    ShardReplicaRole, ShardReplicaState,
};

use super::state::{
    replica_key, StoredNode, StoredNodeState, StoredReplica, StoredRole, StoredState,
};
use super::DurableControlPlane;

impl DurableControlPlane {
    pub(super) fn validate_lease<'a>(
        state: &'a mut StoredState,
        node_id: &str,
        token: u64,
        now: u64,
    ) -> Result<&'a mut StoredNode, Status> {
        let node = state
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| Status::not_found(format!("node {node_id:?} is not registered")))?;
        if token == 0 || token != node.lease_token {
            return Err(Status::failed_precondition(format!(
                "node {node_id:?} lease token does not match"
            )));
        }
        if node.expires_unix_ms <= now {
            return Err(Status::failed_precondition(format!(
                "node {node_id:?} lease expired at {}",
                node.expires_unix_ms
            )));
        }
        Ok(node)
    }

    pub(super) fn register(
        &self,
        request: RegisterNodeRequest,
        now: u64,
    ) -> Result<NodeLease, Status> {
        if request.node_id.trim().is_empty() || request.addr.trim().is_empty() {
            return Err(Status::invalid_argument(
                "node registration needs non-empty node_id and addr",
            ));
        }
        let duration = self.lease_duration(request.lease_ms)?;
        let mut state = self.lock_state()?;
        if let Some(held) = state.nodes.get(&request.node_id) {
            if held.state != StoredNodeState::Expired && held.addr != request.addr {
                return Err(Status::already_exists(format!(
                    "node {:?} is already leased at {:?}",
                    request.node_id, held.addr
                )));
            }
        }
        let token = state.next_token;
        let next_token = token
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("lease token space exhausted"))?;
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("control revision overflow"))?;
        let expires = now
            .checked_add(duration)
            .ok_or_else(|| Status::resource_exhausted("lease expiry overflow"))?;
        let before = state.clone();
        state.next_token = next_token;
        state.nodes.insert(
            request.node_id.clone(),
            StoredNode {
                node_id: request.node_id.clone(),
                addr: request.addr,
                state: StoredNodeState::Active,
                lease_token: token,
                expires_unix_ms: expires,
                capacity: request.capacity.unwrap_or_default().into(),
            },
        );
        state.revision = revision;
        if let Err(error) = self.persist_locked(&state) {
            *state = before;
            return Err(Status::internal(error));
        }
        Ok(NodeLease {
            node_id: request.node_id,
            lease_token: token,
            expires_unix_ms: expires,
            control_revision: state.revision,
            lease_ms: duration,
        })
    }

    pub(super) fn renew(
        &self,
        request: RenewNodeLeaseRequest,
        now: u64,
    ) -> Result<NodeLease, Status> {
        let duration = self.lease_duration(request.lease_ms)?;
        let mut state = self.lock_state()?;
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("control revision overflow"))?;
        let before = state.clone();
        let node = Self::validate_lease(&mut state, &request.node_id, request.lease_token, now)?;
        node.expires_unix_ms = now
            .checked_add(duration)
            .ok_or_else(|| Status::resource_exhausted("lease expiry overflow"))?;
        if let Some(capacity) = request.capacity {
            node.capacity = capacity.into();
        }
        let lease = NodeLease {
            node_id: node.node_id.clone(),
            lease_token: node.lease_token,
            expires_unix_ms: node.expires_unix_ms,
            control_revision: revision,
            lease_ms: duration,
        };
        state.revision = revision;
        if let Err(error) = self.persist_locked(&state) {
            *state = before;
            return Err(Status::internal(error));
        }
        Ok(lease)
    }

    pub(super) fn drain(&self, request: DrainNodeRequest, now: u64) -> Result<(), Status> {
        let mut state = self.lock_state()?;
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("control revision overflow"))?;
        let before = state.clone();
        let node = Self::validate_lease(&mut state, &request.node_id, request.lease_token, now)?;
        node.state = StoredNodeState::Draining;
        state.revision = revision;
        if let Err(error) = self.persist_locked(&state) {
            *state = before;
            return Err(Status::internal(error));
        }
        Ok(())
    }

    pub(super) fn report(&self, request: ReportShardRequest, now: u64) -> Result<(), Status> {
        let replica = request
            .replica
            .ok_or_else(|| Status::invalid_argument("shard report is missing replica state"))?;
        if replica.shard_id.trim().is_empty() {
            return Err(Status::invalid_argument("shard report needs shard_id"));
        }
        if !replica.closed.is_empty() {
            return self.report_closed(&request.node_id, request.lease_token, replica, now);
        }
        let role = Self::checked_report(&replica)?;
        let mut state = self.lock_state()?;
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("control revision overflow"))?;
        let before = state.clone();
        let node_addr =
            Self::validate_lease(&mut state, &request.node_id, request.lease_token, now)?
                .addr
                .clone();
        if !replica.node_id.is_empty() && replica.node_id != request.node_id {
            return Err(Status::invalid_argument(
                "shard report node_id differs from the lease owner",
            ));
        }
        Self::check_range_is_free(&state, &replica)?;
        let addr = Self::shard_addr(&state, &request.node_id, &node_addr, replica.addr)?;
        let key = replica_key(&replica.shard_id, &request.node_id);
        state.replicas.insert(
            key,
            StoredReplica {
                shard_id: replica.shard_id,
                node_id: request.node_id,
                addr,
                generation: replica.generation,
                hash_lo: replica.hash_lo,
                hash_hi: replica.hash_hi,
                slot_offset: replica.slot_offset,
                slot_limit: replica.slot_limit,
                rows: replica.rows,
                bytes: replica.bytes,
                role,
                ready: replica.ready,
                scoring_fingerprint: replica.scoring_fingerprint,
                analysis_fingerprint: replica.analysis_fingerprint,
                immutable_segments: replica.immutable_segments,
                tombstones: replica.tombstones,
                closed: String::new(),
            },
        );
        state.revision = revision;
        if let Err(error) = self.persist_locked(&state) {
            *state = before;
            return Err(Status::internal(error));
        }
        Ok(())
    }

    /// The role of a reported open copy, once its fields are consistent.
    fn checked_report(replica: &ShardReplicaState) -> Result<StoredRole, Status> {
        let role = match ShardReplicaRole::try_from(replica.role) {
            Ok(ShardReplicaRole::Primary) => StoredRole::Primary,
            Ok(ShardReplicaRole::Replica) => StoredRole::Replica,
            _ => {
                return Err(Status::invalid_argument(
                    "shard report needs PRIMARY or REPLICA role",
                ))
            }
        };
        if replica.hash_lo > replica.hash_hi {
            return Err(Status::invalid_argument(
                "shard report hash range is inverted",
            ));
        }
        if replica.tombstones > replica.rows {
            return Err(Status::invalid_argument(
                "shard tombstone count exceeds physical rows",
            ));
        }
        crate::slot_range::check_reported(
            &format!("shard {:?}", replica.shard_id),
            replica.slot_offset,
            replica.slot_limit,
            replica.rows,
        )
        .map_err(Status::invalid_argument)?;
        Ok(role)
    }

    /// A copy the node holds files of but could not open: mark the copy
    /// this plane recorded for that node not ready and keep the reason,
    /// so the next topology routes nothing to it. The rest of the record
    /// stays as last reported, since the node may not be able to read it.
    /// A copy this plane never recorded on the node needs no change.
    fn report_closed(
        &self,
        node_id: &str,
        lease_token: u64,
        replica: ShardReplicaState,
        now: u64,
    ) -> Result<(), Status> {
        let only_named = ShardReplicaState {
            shard_id: replica.shard_id.clone(),
            closed: replica.closed.clone(),
            collection: replica.collection.clone(),
            node_id: replica.node_id.clone(),
            ..Default::default()
        };
        if replica != only_named {
            return Err(Status::invalid_argument(format!(
                "a report of closed shard {:?} names only the shard; it carries other fields",
                replica.shard_id
            )));
        }
        let mut state = self.lock_state()?;
        let before = state.clone();
        Self::validate_lease(&mut state, node_id, lease_token, now)?;
        if !replica.node_id.is_empty() && replica.node_id != node_id {
            return Err(Status::invalid_argument(
                "shard report node_id differs from the lease owner",
            ));
        }
        let key = replica_key(&replica.shard_id, node_id);
        let Some(stored) = state.replicas.get_mut(&key) else {
            return Ok(());
        };
        if !stored.ready && stored.closed == replica.closed {
            return Ok(());
        }
        stored.ready = false;
        stored.closed = replica.closed;
        state.revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("control revision overflow"))?;
        if let Err(error) = self.persist_locked(&state) {
            *state = before;
            return Err(Status::internal(error));
        }
        Ok(())
    }

    /// Fail a report whose range overlaps another shard's recorded range
    /// or a range a queued split holds. Copies of the reported shard share
    /// its range and are not compared.
    fn check_range_is_free(state: &StoredState, report: &ShardReplicaState) -> Result<(), Status> {
        let mut names = vec![(
            format!("shard {:?}", report.shard_id),
            report.slot_offset,
            report.slot_limit,
        )];
        names.extend(recorded_ranges(state, &report.shard_id, None));
        check_named_ranges(&names).map_err(Status::invalid_argument)
    }

    /// The listener a reported copy is served on: the node's registered
    /// address when the report leaves it empty, else the address the
    /// report names — the lease owner vouches for its own listeners
    /// (one per shard, one per placed replica), and another node's
    /// registered address is not one of them.
    pub(super) fn shard_addr(
        state: &StoredState,
        node_id: &str,
        node_addr: &str,
        reported: String,
    ) -> Result<String, Status> {
        if reported.is_empty() {
            return Ok(node_addr.to_string());
        }
        if let Some(other) = state
            .nodes
            .values()
            .find(|other| other.node_id != node_id && other.addr == reported)
        {
            return Err(Status::invalid_argument(format!(
                "shard addr {reported:?} is the registered address of node {:?}, not a listener \
                 of node {node_id:?}",
                other.node_id
            )));
        }
        Ok(reported)
    }
}

/// Every recorded shard's range except `shard_id`'s, and every range a
/// queued split holds except `action`'s, each named for an error.
pub(super) fn recorded_ranges(
    state: &StoredState,
    shard_id: &str,
    action: Option<u64>,
) -> Vec<(String, u64, Option<u64>)> {
    let shards = state
        .replicas
        .values()
        .filter(|stored| stored.shard_id != shard_id)
        .map(|stored| {
            (
                format!("shard {:?}", stored.shard_id),
                stored.slot_offset,
                stored.slot_limit,
            )
        });
    let reserved = state
        .actions
        .iter()
        .filter(|queued| Some(queued.action_id) != action)
        .flat_map(|queued| {
            queued
                .child_slot_ranges
                .iter()
                .enumerate()
                .map(move |(child, &(offset, limit))| {
                    (
                        format!("child {child} of queued split {}", queued.action_id),
                        offset,
                        Some(limit),
                    )
                })
        });
    shards.chain(reserved).collect()
}

/// [`crate::slot_range::check_disjoint`] over named ranges.
pub(super) fn check_named_ranges(names: &[(String, u64, Option<u64>)]) -> Result<(), String> {
    let ranges: Vec<crate::slot_range::StatedRange<'_>> = names
        .iter()
        .map(
            |(shard, slot_offset, slot_limit)| crate::slot_range::StatedRange {
                shard,
                slot_offset: *slot_offset,
                slot_limit: *slot_limit,
            },
        )
        .collect();
    crate::slot_range::check_disjoint(&ranges)
}
