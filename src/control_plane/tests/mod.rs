//! Control-plane tests: balance planning, reconciliation, and topology.

mod absent_copies;
mod analysis;
mod balance;
mod closed;
mod compacted;
mod first_ids;
mod forced_replaced;
mod former_primaries;
mod given_up;
mod grants;
mod late_reports;
mod leftover_copies;
mod lost_primaries;
mod lost_shards;
mod moves;
mod needed_copies;
mod other_rows;
mod promotion;
mod random_clusters;
mod reconcile;
mod replaced;
mod restarted;
mod restored_primary;
mod retired_copies;
mod slot_limits;
mod took_in;
mod took_over;
mod topology;

use std::ops::RangeInclusive;
use std::sync::atomic::AtomicU64;

use crate::pb::{
    CompletePlacementActionRequest, DrainNodeRequest, NodeCapacity, NodeLease, NodeResidency,
    PlacementActionKind, RegisterNodeRequest, RenewNodeLeaseRequest, ReportShardRequest,
    ShardReplicaRole, ShardReplicaState,
};

use super::*;

/// Above every number that a test has used before.
pub(super) fn next_number() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    LAST.fetch_add(1, Ordering::Relaxed) + 1
}

fn register(
    plane: &DurableControlPlane,
    id: &str,
    addr: &str,
    domain: &str,
    now: u64,
) -> NodeLease {
    plane
        .register(
            RegisterNodeRequest {
                collection: String::new(),
                node_id: id.into(),
                addr: addr.into(),
                capacity: Some(NodeCapacity {
                    disk_bytes: 1_000,
                    failure_domain: domain.into(),
                    ..Default::default()
                }),
                lease_ms: 10_000,
                grants_revision: 0,
            },
            now,
        )
        .unwrap()
}

/// A ready replica of `shard` at generation 7 over `range`, with the
/// fixture fingerprints and a log position at clock `rows` of WAL
/// generation 1, as a copy that applied one record per row states it.
fn replica_state(
    shard: &str,
    role: ShardReplicaRole,
    rows: u64,
    segments: u32,
    range: RangeInclusive<u64>,
) -> ShardReplicaState {
    ShardReplicaState {
        shard_id: shard.into(),
        generation: 7,
        hash_lo: *range.start(),
        hash_hi: *range.end(),
        rows,
        role: role as i32,
        ready: true,
        scoring_fingerprint: "score-v1".into(),
        analysis_fingerprint: "analysis-v1".into(),
        immutable_segments: segments,
        log_position: Some(crate::pb::LogPosition {
            wal_generation: 1,
            clock: rows,
            log_id: "log-a".into(),
            made_from: None,
            earlier: Vec::new(),
            took_in: Vec::new(),
            quiet_since: None,
        }),
        ..Default::default()
    }
}

/// Report `replica` as held by `lease`'s node.
fn report_replica(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    replica: ShardReplicaState,
    now: u64,
) {
    plane
        .report(
            ReportShardRequest {
                collection: String::new(),
                node_id: lease.node_id.clone(),
                lease_token: lease.lease_token,
                number: next_number(),
                replica: Some(replica),
            },
            now,
        )
        .unwrap();
}

/// Report a replica of `shard` that covers the whole hash space.
fn report(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    shard: &str,
    role: ShardReplicaRole,
    rows: u64,
    segments: u32,
    now: u64,
) {
    let replica = replica_state(shard, role, rows, segments, 0..=u64::MAX);
    report_replica(plane, lease, replica, now);
}

/// A node with an observed rate and a residency, renewed so the
/// capacity is stored.
fn measured(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    domain: &str,
    rate: u64,
    observed: u64,
    residency: NodeResidency,
    now: u64,
) {
    plane
        .renew(
            RenewNodeLeaseRequest {
                collection: String::new(),
                node_id: lease.node_id.clone(),
                lease_token: lease.lease_token,
                capacity: Some(NodeCapacity {
                    disk_bytes: 1_000,
                    failure_domain: domain.into(),
                    scan_bytes_per_second: rate,
                    scan_rate_observed_unix_ms: observed,
                    scan_rate_samples: 8,
                    scan_rate_window_ms: 600_000,
                    residency: residency as i32,
                    ..Default::default()
                }),
                lease_ms: 10_000,
                grants_revision: 0,
            },
            now,
        )
        .unwrap();
}

/// A primary shard on `lease`'s node at its own listener address.
fn primary_at(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    shard: &str,
    addr: &str,
    rows: u64,
    now: u64,
) {
    plane
        .report(
            ReportShardRequest {
                collection: String::new(),
                node_id: lease.node_id.clone(),
                lease_token: lease.lease_token,
                number: next_number(),
                replica: Some(ShardReplicaState {
                    shard_id: shard.into(),
                    addr: addr.into(),
                    generation: 7,
                    hash_lo: 0,
                    hash_hi: u64::MAX,
                    rows,
                    role: ShardReplicaRole::Primary as i32,
                    ready: true,
                    scoring_fingerprint: "score-v1".into(),
                    analysis_fingerprint: "analysis-v1".into(),
                    immutable_segments: 1,
                    ..Default::default()
                }),
            },
            now,
        )
        .unwrap();
}

fn action_output(
    shard_id: &str,
    generation: u64,
    hash_lo: u64,
    hash_hi: u64,
    rows: u64,
) -> ShardReplicaState {
    ShardReplicaState {
        shard_id: shard_id.into(),
        generation,
        hash_lo,
        hash_hi,
        rows,
        role: ShardReplicaRole::Primary as i32,
        ready: true,
        scoring_fingerprint: "score-v1".into(),
        analysis_fingerprint: "analysis-v1".into(),
        immutable_segments: 1,
        log_position: Some(crate::pb::LogPosition {
            wal_generation: 1,
            clock: rows,
            log_id: format!("log-{shard_id}"),
            made_from: None,
            earlier: Vec::new(),
            took_in: Vec::new(),
            quiet_since: None,
        }),
        ..Default::default()
    }
}

/// Node `node_id` has reported that its copies take no more writes, for `action`.
fn stops_writes(plane: &DurableControlPlane, node_id: &str, action: u64) {
    let mut state = plane.lock_state().unwrap();
    let copies = state.replicas.values_mut();
    for held in copies.filter(|held| held.node_id == node_id) {
        held.closed_for = action;
    }
}

/// Complete `action_id` as `lease`'s node with `outputs`.
fn complete(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    action_id: u64,
    outputs: Vec<ShardReplicaState>,
    now: u64,
) -> Result<(), tonic::Status> {
    plane.complete_action(
        CompletePlacementActionRequest {
            collection: String::new(),
            node_id: lease.node_id.clone(),
            lease_token: lease.lease_token,
            number: next_number(),
            action_id,
            outputs,
        },
        now,
    )
}
