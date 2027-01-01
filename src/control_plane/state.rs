//! The durable control state as stored: nodes, replicas, routes, and actions.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::pb::{NodeCapacity, PlacementActionKind};

pub(super) use super::log_position::StoredLogPosition;
use super::storage;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub(super) enum StoredNodeState {
    Active,
    Draining,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredCapacity {
    pub(super) disk_bytes: u64,
    pub(super) used_disk_bytes: u64,
    pub(super) memory_bytes: u64,
    pub(super) search_threads: u32,
    pub(super) failure_domain: String,
    /// Absent in state files written before the fields existed.
    #[serde(default)]
    pub(super) scan_bytes_per_second: u64,
    #[serde(default)]
    pub(super) scan_rate_observed_unix_ms: u64,
    #[serde(default)]
    pub(super) scan_rate_samples: u32,
    #[serde(default)]
    pub(super) scan_rate_window_ms: u64,
    /// `NodeResidency` as its wire number; 0 is unspecified.
    #[serde(default)]
    pub(super) residency: i32,
}

impl From<NodeCapacity> for StoredCapacity {
    fn from(value: NodeCapacity) -> Self {
        Self {
            disk_bytes: value.disk_bytes,
            used_disk_bytes: value.used_disk_bytes,
            memory_bytes: value.memory_bytes,
            search_threads: value.search_threads,
            failure_domain: value.failure_domain,
            scan_bytes_per_second: value.scan_bytes_per_second,
            scan_rate_observed_unix_ms: value.scan_rate_observed_unix_ms,
            scan_rate_samples: value.scan_rate_samples,
            scan_rate_window_ms: value.scan_rate_window_ms,
            residency: value.residency,
        }
    }
}

impl From<&StoredCapacity> for NodeCapacity {
    fn from(value: &StoredCapacity) -> Self {
        Self {
            disk_bytes: value.disk_bytes,
            used_disk_bytes: value.used_disk_bytes,
            memory_bytes: value.memory_bytes,
            search_threads: value.search_threads,
            failure_domain: value.failure_domain.clone(),
            scan_bytes_per_second: value.scan_bytes_per_second,
            scan_rate_observed_unix_ms: value.scan_rate_observed_unix_ms,
            scan_rate_samples: value.scan_rate_samples,
            scan_rate_window_ms: value.scan_rate_window_ms,
            residency: value.residency,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredNode {
    pub(super) node_id: String,
    pub(super) addr: String,
    pub(super) state: StoredNodeState,
    pub(super) lease_token: u64,
    /// When the last lease ends that the node can go by. A shorter one after it does
    /// not end earlier, because its answer can be lost.
    pub(super) expires_unix_ms: u64,
    pub(super) capacity: StoredCapacity,
    /// The number of the last report or completed action that the plane took
    /// under this lease.
    #[serde(default)]
    pub(super) heard: u64,
    /// The longest that the node can go by a lease from when it asked for the last
    /// one. A state from before this was noted does not say it, and the node can have
    /// asked for the longest one that there is.
    #[serde(default = "longest_lease_ms")]
    pub(super) lease_ms: u64,
    /// What the node can go by for the writes of each shard.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) grants: BTreeMap<String, StoredGrant>,
}

/// The longest lease that the plane grants.
pub(super) const LONGEST_LEASE_MS: u64 = 300_000;

fn longest_lease_ms() -> u64 {
    LONGEST_LEASE_MS
}

/// The right of a node to the writes of one shard ([`super::grants`]).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredGrant {
    /// The revision of the last lease that has it.
    pub(super) revision: u64,
    /// That of the last one that lets it outlast the lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) outlasting: Option<u64>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub(super) enum StoredRole {
    Primary,
    Replica,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredReplica {
    pub(super) shard_id: String,
    pub(super) node_id: String,
    pub(super) addr: String,
    pub(super) generation: u64,
    pub(super) hash_lo: u64,
    pub(super) hash_hi: u64,
    pub(super) slot_offset: u64,
    /// The shard's exclusive id limit as last reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) slot_limit: Option<u64>,
    pub(super) rows: u64,
    pub(super) bytes: u64,
    pub(super) role: StoredRole,
    /// The copy has its data and may be chosen to take over or be forced: not
    /// that searches go to it. A copy of an earlier primary stays ready, since it
    /// can hold the only copy of a row, while routes and the count of copies leave
    /// it out until it has the new primary's image (`is_of_an_earlier_primary`).
    pub(super) ready: bool,
    pub(super) scoring_fingerprint: String,
    pub(super) analysis_fingerprint: String,
    pub(super) immutable_segments: u32,
    pub(super) tombstones: u64,
    /// How far the copy's log reaches, as last reported; `None` when the
    /// copy stated no position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) log_position: Option<StoredLogPosition>,
    /// How many whole rows the copy has past that position, as last reported.
    #[serde(default)]
    pub(super) rows_past_position: u64,
    /// How many documents, vectors and deletes the copy has past that position, as last
    /// reported.
    #[serde(default)]
    pub(super) parts_past_position: u64,
    /// The first log of the shard that this is a copy of, as its node stated it: empty
    /// when the shard has none, and nothing when the node did not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) first_log_id: Option<String>,
    /// Whether the node has reported or made the copy since it registered last,
    /// and since a removal of it was last called off. Before that, the node can
    /// have another disk, or have removed the copy.
    #[serde(default)]
    pub(super) confirmed: bool,
    /// Why the node does not serve this copy, which it has not removed; empty
    /// when it does. A closed copy is never ready.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(super) closed: String,
    /// The action for which the node has closed this copy for clients; 0 while it
    /// lets them in.
    #[serde(default)]
    pub(super) closed_for: u64,
    /// The copy action for which this copy asks its source to take no more writes;
    /// 0 for none.
    #[serde(default)]
    pub(super) asks_to_close_for: u64,
    /// Nothing of this copy is on its node any more, by what that has recorded.
    #[serde(default)]
    pub(super) removed: bool,
    /// An operator gave the copy up (give-up-copy); absent means no.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) given_up: bool,
    /// The node's configuration names the shard, so it takes no copy of it.
    #[serde(default)]
    pub(super) configured: bool,
    /// Whether another copy has become the primary since this one was made. It
    /// does not get the rows that the primary has taken from then on, so no search
    /// goes to it before it is made again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) is_of_an_earlier_primary: bool,
    /// The node keeps the copy's rows and turned the primary's image down
    /// (`ShardReplicaState.keeps_its_rows`), as last reported.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) keeps_its_rows: bool,
    /// Where this copy took the shard over, with the proof that it held no other
    /// row then (`took_over`). `None` when the plane did not see that proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) took_over: Option<super::took_over::StoredTakeover>,
    /// How many reports of the shard's primary the plane has taken since this copy came
    /// to stand where it does, up to [`PRIMARY_HAS_SPOKEN`].
    #[serde(default)]
    pub(super) primary_reports: u8,
}

/// The reports of a primary after which the last one was made later than the report of a
/// copy that came before them. The first can have been on its way already, and a node
/// makes the next one only when that one has ended.
pub(super) const PRIMARY_HAS_SPOKEN: u8 = 2;

/// A promotion an operator forced, with what it gave up.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredForcedPromotion {
    pub(super) shard_id: String,
    pub(super) node_id: String,
    pub(super) replaced_node_id: String,
    pub(super) records_given_up: Option<u64>,
    pub(super) replaced_position: Option<StoredLogPosition>,
    pub(super) promoted_position: Option<StoredLogPosition>,
    pub(super) unix_ms: u64,
}

impl StoredReplica {
    /// Whether this one is there, so that another copy can be removed or this one
    /// can become the primary.
    pub(super) fn is_sure(&self) -> bool {
        self.ready && self.confirmed
    }

    /// The reports of the primary that count for this copy when it stands at `now`: none
    /// once it has moved.
    pub(super) fn primary_reports_at(&self, now: Option<&StoredLogPosition>) -> u8 {
        let has_moved = match (&self.log_position, now) {
            (Some(was), Some(now)) => !was.same_log(now) || was.clock != now.clock,
            _ => true,
        };
        match has_moved {
            true => 0,
            false => self.primary_reports,
        }
    }

    pub(super) fn is_closed(&self) -> bool {
        !self.closed.is_empty()
    }

    /// How much the copy has past the place that it states, to compare with a copy at the
    /// same place. Whole rows go first: two rounds that began at different times join
    /// documents and vectors otherwise, and then one copy can have whole rows, the other
    /// more documents, and neither has all of the other.
    pub(super) fn past_its_place(&self) -> (u64, u64) {
        (self.rows_past_position, self.parts_past_position)
    }

    /// Whether the node neither replaces nor removes this copy for the plane.
    pub(super) fn stays_as_it_is(&self) -> bool {
        self.is_closed() || self.configured
    }

    /// Whether this is a primary that no other copy may replace while its node
    /// holds a lease: it is closed, and can have writes that they lack.
    pub(super) fn is_closed_primary(&self) -> bool {
        self.role == StoredRole::Primary && self.is_closed()
    }

    /// Whether this shard and `other` can hold the same rows, or a part of
    /// them, as far as their analyzers tell. A node reports one fingerprint
    /// per text field, all zeros while no row uses it. Which rows a split
    /// child got, or a replica so far, decides that, so such a field agrees
    /// with any other. Text whose rows name no analyzer is reported as
    /// `unnamed`, which agrees with itself.
    pub(super) fn analyzes_like(&self, other: &Self) -> bool {
        let fields = |replica: &Self| replica.analysis_fingerprint.split(',').count();
        let open = |field: &str| !field.is_empty() && field.bytes().all(|digit| digit == b'0');
        let pairs = self.analysis_fingerprint.split(',');
        let mut pairs = pairs.zip(other.analysis_fingerprint.split(','));
        fields(self) == fields(other) && pairs.all(|(a, b)| a == b || open(a) || open(b))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredRoute {
    pub(super) addr: String,
    pub(super) replica: Option<String>,
    pub(super) hash_lo: u64,
    pub(super) hash_hi: u64,
    /// The shard's first id. A route stored before it was recorded lacks it,
    /// and so differs from the one its shard's report asks for: the next
    /// reconciliation publishes the route with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) slot_offset: Option<u64>,
}

impl StoredRoute {
    /// Whether this has `copy` as its primary or its replica. A node can serve
    /// several shards at one address, so the range counts too.
    pub(super) fn leads_to(&self, copy: &StoredReplica) -> bool {
        let is_at = |addr: &str| addr == copy.addr;
        (self.hash_lo, self.hash_hi) == (copy.hash_lo, copy.hash_hi)
            && (is_at(&self.addr) || self.replica.as_deref().is_some_and(is_at))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredTopology {
    pub(super) generation: u64,
    pub(super) routes: Vec<StoredRoute>,
}

impl StoredTopology {
    /// Whether a route has `copy` as its primary or its replica.
    pub(super) fn leads_to(&self, copy: &StoredReplica) -> bool {
        self.routes.iter().any(|route| route.leads_to(copy))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredAction {
    pub(super) action_id: u64,
    pub(super) kind: i32,
    pub(super) shard_id: String,
    pub(super) peer_shard_id: String,
    #[serde(default)]
    pub(super) peer_source_generation: u64,
    pub(super) source_node_id: String,
    pub(super) target_node_id: String,
    pub(super) source_generation: u64,
    pub(super) target_generation: u64,
    pub(super) hash_lo: u64,
    pub(super) hash_hi: u64,
    pub(super) reason: String,
    /// SPLIT_SHARD: each child's reserved `(slot_offset, slot_limit)`,
    /// held for as long as the action is queued.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) child_slot_ranges: Vec<(u64, u64)>,
}

/// A shard that a split or a merge has replaced, as it was then.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredReplaced {
    pub(super) shard_id: String,
    /// The generation it was replaced at. Every output has a higher one.
    pub(super) generation: u64,
    pub(super) hash_lo: u64,
    pub(super) hash_hi: u64,
    pub(super) slot_offset: u64,
    /// The first log of the shard ([`StoredReplica::first_log_id`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) first_log_id: Option<String>,
    /// The copies on other nodes whose removal is not queued yet, and the ones under
    /// this name that have rows of another shard, which are not removed. One that was
    /// still on its way has no address.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) copies: Vec<StoredReplica>,
}

/// An action the last reconcile found due but could not queue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredRefusal {
    pub(super) shard_id: String,
    pub(super) kind: i32,
    pub(super) reason: String,
}

pub(super) struct ActionSpec<'a> {
    pub(super) kind: PlacementActionKind,
    pub(super) peer_shard_id: String,
    pub(super) peer_source_generation: u64,
    pub(super) target_node_id: String,
    pub(super) target_generation: u64,
    pub(super) reason: &'a str,
    pub(super) child_slot_ranges: Vec<(u64, u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredState {
    pub(super) format: u32,
    /// The collection this plane governs; empty in
    /// state written before collections, written on the first open under
    /// a named collection.
    #[serde(default)]
    pub(super) collection: String,
    /// The identity of this state ([`crate::pb::ClusterPlan::control_history`]),
    /// drawn once, when the plane makes a new, empty state. A file without one
    /// is refused: giving an old backup a new identity would make every node
    /// follow it as a newer state.
    pub(super) state_id: String,
    pub(super) revision: u64,
    pub(super) next_token: u64,
    pub(super) next_action: u64,
    pub(super) topology: StoredTopology,
    pub(super) history: Vec<StoredTopology>,
    #[serde(deserialize_with = "storage::unique_map")]
    pub(super) nodes: BTreeMap<String, StoredNode>,
    #[serde(deserialize_with = "storage::unique_map")]
    pub(super) replicas: BTreeMap<String, StoredReplica>,
    pub(super) actions: Vec<StoredAction>,
    #[serde(default, deserialize_with = "storage::unique_set")]
    pub(super) completed_actions: BTreeSet<u64>,
    /// What the last reconcile could not queue, with the reason.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) refused: Vec<StoredRefusal>,
    /// Promotions forced with ForcePromoteReplica, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) forced_promotions: Vec<StoredForcedPromotion>,
    /// The latest shards that splits and merges have replaced, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) replaced: Vec<StoredReplaced>,
}

impl Default for StoredState {
    fn default() -> Self {
        Self {
            format: 1,
            collection: String::new(),
            state_id: String::new(),
            revision: 1,
            next_token: 1,
            next_action: 1,
            topology: StoredTopology {
                generation: 0,
                routes: Vec::new(),
            },
            history: Vec::new(),
            nodes: BTreeMap::new(),
            replicas: BTreeMap::new(),
            actions: Vec::new(),
            completed_actions: BTreeSet::new(),
            refused: Vec::new(),
            forced_promotions: Vec::new(),
            replaced: Vec::new(),
        }
    }
}

/// Why a control state file does not open, naming the way out when it was
/// written before state ids.
pub(super) fn parse_error(path: &Path, bytes: &[u8], error: &serde_json::Error) -> String {
    let value: Option<serde_json::Value> = serde_json::from_slice(bytes).ok();
    match value.as_ref().and_then(serde_json::Value::as_object) {
        Some(fields) if !fields.contains_key("state_id") => without_id(path),
        _ => format!("parse control state {}: {error}", path.display()),
    }
}

/// The refusal of a state file that names no state id.
pub(super) fn without_id(path: &Path) -> String {
    format!(
        "control state {} names no state_id: it was written before control states had \
         identities. With every control service stopped, add \"state_id\" with a new random \
         value (32 hex digits) to the file, then start the service; the node agents follow \
         that state from then on",
        path.display()
    )
}

/// A new state's identity: 16 random bytes in hex.
pub(super) fn new_state_id() -> Result<String, String> {
    crate::wal::new_log_id().map_err(|error| format!("draw a control state id: {error}"))
}

pub(super) fn replica_key(shard_id: &str, node_id: &str) -> String {
    format!("{shard_id}\0{node_id}")
}
