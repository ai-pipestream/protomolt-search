//! Node membership: registration, lease renewal, drain, and shard reports.

use tonic::Status;

use crate::pb::{
    DrainNodeRequest, NodeLease, PlacementActionKind, RegisterNodeRequest, RenewNodeLeaseRequest,
    ReportShardRequest, ShardReplicaRole, ShardReplicaState,
};

use super::state::{
    replica_key, StoredLogPosition, StoredNode, StoredNodeState, StoredReplica, StoredRole,
    StoredState, PRIMARY_HAS_SPOKEN,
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
        // Another call can have found it expired while this one waited for the lock.
        if node.expires_unix_ms <= now || node.state == StoredNodeState::Expired {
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
        let heard = request.grants_revision;
        let held = state.nodes.remove(&request.node_id);
        let expires = expires.max(held.as_ref().map_or(0, |held| held.expires_unix_ms));
        state.next_token = next_token;
        state.nodes.insert(
            request.node_id.clone(),
            StoredNode {
                node_id: request.node_id.clone(),
                addr: request.addr,
                state: StoredNodeState::Active,
                lease_token: token,
                expires_unix_ms: expires,
                lease_ms: expires - now,
                capacity: request.capacity.unwrap_or_default().into(),
                heard: 0,
                grants: held.map(|held| held.grants).unwrap_or_default(),
            },
        );
        let copies = state.replicas.values_mut();
        for copy in copies.filter(|copy| copy.node_id == request.node_id) {
            copy.confirmed = false;
        }
        let write_grants = Self::grant_writes(&mut state, &request.node_id, heard, revision);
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
            write_grants,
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
        let heard = request.grants_revision;
        node.expires_unix_ms = now
            .checked_add(duration)
            .ok_or_else(|| Status::resource_exhausted("lease expiry overflow"))?
            .max(node.expires_unix_ms);
        node.lease_ms = node.expires_unix_ms - now;
        if let Some(capacity) = request.capacity {
            node.capacity = capacity.into();
        }
        let mut lease = NodeLease {
            node_id: node.node_id.clone(),
            lease_token: node.lease_token,
            expires_unix_ms: node.expires_unix_ms,
            control_revision: revision,
            lease_ms: duration,
            write_grants: Vec::new(),
        };
        lease.write_grants = Self::grant_writes(&mut state, &request.node_id, heard, revision);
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

    /// What the plane keeps of a takeover by the copy `held` after its report of
    /// `replica` (`took_over::after_report`). Of the report as the node sent it: the
    /// plane keeps of the logs it took in only those another copy stands in, which
    /// can leave out the one it followed.
    fn took_over_after(
        held: Option<&StoredReplica>,
        replica: &ShardReplicaState,
    ) -> Option<super::took_over::StoredTakeover> {
        let reported = replica.log_position.clone().map(StoredLogPosition::from);
        super::took_over::after_report(held, reported.as_ref())
    }

    /// The copy that a report states, and its role, or why the report is refused.
    fn reported_replica(
        replica: Option<ShardReplicaState>,
    ) -> Result<(ShardReplicaState, StoredRole), Status> {
        let replica = replica
            .ok_or_else(|| Status::invalid_argument("shard report is missing replica state"))?;
        let role = Self::checked_report(&replica)?;
        Ok((replica, role))
    }

    pub(super) fn report(&self, request: ReportShardRequest, now: u64) -> Result<(), Status> {
        let (replica, role) = Self::reported_replica(request.replica)?;
        let mut state = self.lock_state()?;
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("control revision overflow"))?;
        let before = state.clone();
        let node = Self::validate_lease(&mut state, &request.node_id, request.lease_token, now)?;
        Self::check_is_next(node, request.number)?;
        let node_addr = node.addr.clone();
        if !replica.node_id.is_empty() && replica.node_id != request.node_id {
            return Err(Status::invalid_argument(
                "shard report node_id differs from the lease owner",
            ));
        }
        if Self::gives_up_a_leftover(&mut state, &replica, &request.node_id) {
            Self::has_heard(&mut state, &request.node_id, request.number);
            state.revision = revision;
            return self.persist_or_restore(&mut state, before);
        }
        Self::check_not_replaced(&state, &replica)?;
        Self::check_range_is_free(&state, &replica)?;
        let addr = Self::shard_addr(&state, &request.node_id, &node_addr, replica.addr.clone())?;
        let key = replica_key(&replica.shard_id, &request.node_id);
        if !replica.closed.is_empty() {
            Self::check_is_expected(&state, &key, &replica.shard_id, &request.node_id)?;
        }
        // The plane gives the roles. A node reads its own from a plan, and
        // another copy can have become the primary since.
        let role = Self::recorded_role(&state, &key, role);
        let closed_for = Self::closed_for(&mut state, &replica, &request.node_id)?;
        Self::has_heard(&mut state, &request.node_id, request.number);
        let held = state.replicas.get(&key);
        let is_of_an_earlier_primary = held.is_some_and(|it| it.is_of_an_earlier_primary);
        let log_position = Self::position_of(&state, &replica, &request.node_id);
        let took_over = Self::took_over_after(held, &replica);
        let primary_reports = held.map_or(0, |it| it.primary_reports_at(log_position.as_ref()));
        Self::count_report(&mut state, &replica.shard_id, &request.node_id, role);
        let ready = Self::counts_as_ready(&replica, role);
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
                ready,
                scoring_fingerprint: replica.scoring_fingerprint,
                analysis_fingerprint: replica.analysis_fingerprint,
                immutable_segments: replica.immutable_segments,
                tombstones: replica.tombstones,
                log_position,
                rows_past_position: replica.rows_past_position,
                parts_past_position: replica.parts_past_position,
                first_log_id: replica.first_log_id,
                confirmed: true,
                closed: replica.closed,
                closed_for,
                asks_to_close_for: replica.asks_to_close_for,
                removed: replica.removed,
                given_up: replica.removed && replica.given_up,
                configured: replica.configured,
                is_of_an_earlier_primary,
                keeps_its_rows: replica.keeps_its_rows,
                took_over,
                primary_reports,
            },
        );
        state.revision = revision;
        self.persist_or_restore(&mut state, before)
    }

    /// A copy that keeps its rows is the primary only when an operator had it lead: its
    /// rows are the shard's then, also in a report that its node made before it heard.
    fn counts_as_ready(replica: &ShardReplicaState, role: StoredRole) -> bool {
        let is_there = replica.closed.is_empty() && !replica.removed;
        let leads_by_force = role == StoredRole::Primary && replica.keeps_its_rows && is_there;
        replica.ready || leads_by_force
    }

    /// Keep the change of `state`, or take it back to `before`.
    fn persist_or_restore(
        &self,
        state: &mut StoredState,
        before: StoredState,
    ) -> Result<(), Status> {
        let kept = self.persist_locked(state).map_err(Status::internal);
        if kept.is_err() {
            *state = before;
        }
        kept
    }

    /// Refuse what a node said before something that the plane has taken. It can
    /// say that a shard is closed which takes writes again, or that a copy is
    /// there which the node has removed.
    pub(super) fn check_is_next(node: &StoredNode, number: u64) -> Result<(), Status> {
        if number == 0 {
            return Err(Status::invalid_argument(
                "a shard report or completed action needs a number",
            ));
        }
        if number <= node.heard {
            return Err(Status::aborted(format!(
                "node {:?} has said more since: this is its message {number}, and message {} is \
                 taken already",
                node.node_id, node.heard
            )));
        }
        Ok(())
    }

    /// The position that `node_id` states for its copy in `report`, as the plane
    /// keeps it: of the logs it has taken in, those that another copy stands in. A
    /// primary can name a hundred, and names them all again with each report.
    fn position_of(
        state: &StoredState,
        report: &ShardReplicaState,
        node_id: &str,
    ) -> Option<StoredLogPosition> {
        let mut position = StoredLogPosition::from(report.log_position.clone()?);
        let others = state.replicas.values();
        let others = others.filter(|it| it.shard_id == report.shard_id && it.node_id != node_id);
        position.keep_logs_of(others.filter_map(|it| it.log_position.as_ref()));
        Some(position)
    }

    /// Count a report for each other copy of the shard, when the copy on `node_id` that it
    /// is about has the `role` of the primary.
    fn count_report(state: &mut StoredState, shard_id: &str, node_id: &str, role: StoredRole) {
        if role != StoredRole::Primary {
            return;
        }
        let copies = state.replicas.values_mut();
        for copy in copies.filter(|it| it.shard_id == shard_id && it.node_id != node_id) {
            copy.primary_reports = (copy.primary_reports + 1).min(PRIMARY_HAS_SPOKEN);
        }
    }

    pub(super) fn has_heard(state: &mut StoredState, node_id: &str, number: u64) {
        if let Some(node) = state.nodes.get_mut(node_id) {
            node.heard = number;
        }
    }

    /// Refuse the report of a closed copy that the plane neither has nor is about
    /// to have. Its node read an older plan, and nothing would ever open such a
    /// copy or take it off the record.
    fn check_is_expected(
        state: &StoredState,
        key: &str,
        shard_id: &str,
        node_id: &str,
    ) -> Result<(), Status> {
        let is_queued = state.actions.iter().any(|action| {
            action.kind == PlacementActionKind::CopyReplica as i32
                && action.shard_id == shard_id
                && action.target_node_id == node_id
        });
        if is_queued || state.replicas.contains_key(key) {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "node {node_id:?} reports its copy of shard {shard_id:?} as closed, and the plane \
             has no such copy"
        )))
    }

    /// The role a report states, after the checks that need no plane state: a shard, a
    /// known role, an ordered hash range, tombstones within the rows, a slot
    /// range that holds the rows, no copy that is both ready and closed, and a
    /// log position that names its log.
    fn checked_report(replica: &ShardReplicaState) -> Result<StoredRole, Status> {
        if replica.shard_id.trim().is_empty() {
            return Err(Status::invalid_argument("shard report needs shard_id"));
        }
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
        if (replica.log_position.as_ref()).is_some_and(|position| position.log_id.is_empty()) {
            return Err(Status::invalid_argument(
                "shard log position needs the log_id of the log it is in",
            ));
        }
        let states = [replica.ready, !replica.closed.is_empty(), replica.removed];
        if states.into_iter().filter(|is_so| *is_so).count() > 1 {
            return Err(Status::invalid_argument(
                "shard report has a copy that is more than one of ready, closed and removed",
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

    /// The role to record for a report. The plane owns roles once it holds
    /// a record: a node reporting from a plan older than a promotion keeps
    /// the recorded role, and the rest of its report (rows, readiness,
    /// position) is taken. Turning the report down would leave a node that
    /// never learns the plan unable to report anything, a draining node
    /// among them.
    fn recorded_role(state: &StoredState, key: &str, role: StoredRole) -> StoredRole {
        match state.replicas.get(key) {
            Some(held) if held.role != role => {
                eprintln!(
                    "warning: control plane: shard {:?} on node {:?} reported as {:?}, \
                     but the plane's record holds {:?}; the record stands",
                    held.shard_id, held.node_id, role, held.role
                );
                held.role
            }
            _ => role,
        }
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
