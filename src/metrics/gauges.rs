//! Gauges sampled at scrape time from live state.

use crate::coordinator::ResultMemoryUse;
use crate::node::WriteMemoryUse;
use crate::vector::ScanMemoryUse;

/// One shard's gauges, sampled at SCRAPE time from live state, so a
/// gauge can never go stale and never needs an update site.
#[derive(Debug, Clone)]
pub struct ShardGauges {
    /// The shard's identity label value: its slot offset, the shard's
    /// name in the global id space.
    pub slot_offset: u64,
    /// Vectors in the shard's index.
    pub vectors: u64,
    /// Documents in the shard's postings.
    pub documents: u64,
    /// The BM25 statistics epoch (advances on every mutation).
    pub stats_epoch: u64,
    /// For how long the oldest document without its vector has kept other
    /// rows out of the shard; 0 where none does.
    pub held_up_seconds: u64,
    /// For how long the shard's log has taken no record.
    pub cannot_log_seconds: u64,
}

/// A live-state gauge sampler for one shard. Returns VALUES rather
/// than rendering text so [`super::render()`] can group all shards' samples of
/// one metric under a single `# TYPE` header, as the exposition
/// format requires.
pub type GaugeProvider = Box<dyn Fn() -> ShardGauges + Send + Sync>;

/// One peer's rejections, sampled at SCRAPE time: the `count` this
/// peer has answered since the member started, labeled by the RPC and
/// the status code so the page and the snapshot carry what the status
/// route serves.
#[derive(Debug, Clone, Default)]
pub struct PeerRejectionGauges {
    /// The peer that answered the rejections.
    pub peer: u64,
    /// The RPC rejected: "append", "vote" or "snapshot".
    pub action: String,
    /// The status code, Debug name ("DataLoss").
    pub code: String,
    /// Rejections answered by this peer since the member started.
    pub count: u64,
}

/// One series of the whole process: name, kind, help text, and its value.
type ProcessSeries<T> = (&'static str, &'static str, &'static str, fn(&T) -> u64);

/// The process's scan memory in page order.
pub(super) const SCAN_MEMORY: [ProcessSeries<ScanMemoryUse>; 4] = [
    (
        "turbovec_scan_memory_used_bytes",
        "gauge",
        "Memory holding sealed vectors arranged for scanning.",
        |memory| memory.used_bytes,
    ),
    (
        "turbovec_scan_memory_needed_bytes",
        "gauge",
        "Memory every open sealed vector image together takes, fully arranged.",
        |memory| memory.needed_bytes,
    ),
    (
        "turbovec_scan_memory_kept_total",
        "counter",
        "Pieces of sealed vector images arranged once and kept.",
        |memory| memory.kept,
    ),
    (
        "turbovec_scan_memory_repeated_total",
        "counter",
        "Pieces arranged for one scan and dropped, because --scan-memory-bytes had no \
         room for them.",
        |memory| memory.repeated,
    ),
];

/// The process's write memory in page order.
pub(super) const WRITE_MEMORY: [ProcessSeries<WriteMemoryUse>; 5] = [
    (
        "turbovec_write_memory_limit_bytes",
        "gauge",
        "Limit on the memory of rows in no segment yet (--write-memory-bytes).",
        |memory| memory.limit_bytes,
    ),
    (
        "turbovec_write_memory_unsealed_bytes",
        "gauge",
        "Memory holding rows in no segment yet, those a seal is writing out included.",
        |memory| memory.unsealed_bytes,
    ),
    (
        "turbovec_write_memory_in_flight_bytes",
        "gauge",
        "Memory holding documents and vectors received and not yet applied.",
        |memory| memory.in_flight_bytes,
    ),
    (
        "turbovec_write_memory_early_seals_total",
        "counter",
        "Tails written out to make room before --seal-tail-docs or a flush asked for it.",
        |memory| memory.early_seals,
    ),
    (
        "turbovec_write_memory_refused_total",
        "counter",
        "Writes refused because the limit was reached and no tail could be written out.",
        |memory| memory.refused,
    ),
];

/// The process's result memory in page order.
pub(super) const RESULT_MEMORY: [ProcessSeries<ResultMemoryUse>; 3] = [
    (
        "turbovec_result_memory_limit_bytes",
        "gauge",
        "Limit on the memory of the identities and texts that streamed searches hold \
         (--result-memory-mib).",
        |memory| memory.limit_bytes,
    ),
    (
        "turbovec_result_memory_used_bytes",
        "gauge",
        "Memory of those identities and texts, past the first MiB of each search.",
        |memory| memory.used_bytes,
    ),
    (
        "turbovec_result_memory_refused_total",
        "counter",
        "Searches refused because the limit had no room for their rows.",
        |memory| memory.refused,
    ),
];

/// One Raft member's gauges, sampled at SCRAPE time from the live host,
/// so a gauge can never go stale and never needs an update site. A
/// process serves at most one member, so the scalars carry no labels;
/// peer rejections are labeled by peer, RPC and code.
#[derive(Debug, Clone, Default)]
pub struct MemberGauges {
    /// Whether the member leads.
    pub is_leader: bool,
    /// Last log index applied to the state machine.
    pub applied_index: u64,
    /// Last log index appended to the log.
    pub last_log_index: u64,
    /// Whether the store awaits its first snapshot.
    pub awaiting_snapshot: bool,
    /// Peer rejections answered, one entry per peer.
    pub peer_rejections: Vec<PeerRejectionGauges>,
    /// Snapshot installs rejected at the announce.
    pub snapshot_rejections: u64,
    /// Bytes of the last snapshot build.
    pub last_snapshot_build_bytes: u64,
    /// Receiver bound of the last snapshot build.
    pub last_snapshot_receiver_bound_bytes: u64,
}

/// A live-state gauge sampler for the Raft member. Returns VALUES
/// rather than rendering text, as [`GaugeProvider`] does.
pub type MemberGaugeProvider = Box<dyn Fn() -> MemberGauges + Send + Sync>;

/// One per-shard gauge series: name, help text, and the value read from
/// one shard's sample.
type ShardGaugeSeries = (&'static str, &'static str, fn(&ShardGauges) -> u64);

/// The per-shard gauge series in page order.
pub(super) const SHARD_GAUGES: [ShardGaugeSeries; 5] = [
    (
        "turbovec_shard_vectors",
        "Vectors in the shard's index.",
        |s| s.vectors,
    ),
    (
        "turbovec_shard_documents",
        "Documents in the shard's postings.",
        |s| s.documents,
    ),
    (
        "turbovec_shard_stats_epoch",
        "BM25 statistics epoch (advances on every mutation).",
        |s| s.stats_epoch,
    ),
    (
        "turbovec_shard_held_up_seconds",
        "How long the oldest document that waits for its vector has kept other rows out.",
        |s| s.held_up_seconds,
    ),
    (
        "turbovec_shard_cannot_log_seconds",
        "Seconds since the shard's log, and so the shard, stopped taking writes; 0 while \
         it takes them.",
        |s| s.cannot_log_seconds,
    ),
];

impl MemberGauges {
    /// The member's unlabeled series in page order: name, kind, help text,
    /// and value.
    pub(super) fn scalars(&self) -> [(&'static str, &'static str, &'static str, u64); 7] {
        [
            (
                "raft_is_leader",
                "gauge",
                "Whether this process's Raft member leads (1) or follows (0).",
                u64::from(self.is_leader),
            ),
            (
                "raft_applied_index",
                "gauge",
                "Last Raft log index applied to the state machine.",
                self.applied_index,
            ),
            (
                "raft_last_log_index",
                "gauge",
                "Last Raft log index appended to the log.",
                self.last_log_index,
            ),
            (
                "raft_awaiting_snapshot",
                "gauge",
                "Whether the store awaits its first snapshot (1) or not (0).",
                u64::from(self.awaiting_snapshot),
            ),
            (
                "raft_snapshot_rejections_total",
                "counter",
                "Snapshot installs rejected at the announce.",
                self.snapshot_rejections,
            ),
            (
                "raft_last_snapshot_build_bytes",
                "gauge",
                "Bytes of the last snapshot build.",
                self.last_snapshot_build_bytes,
            ),
            (
                "raft_last_snapshot_receiver_bound_bytes",
                "gauge",
                "Receiver bound of the last snapshot build.",
                self.last_snapshot_receiver_bound_bytes,
            ),
        ]
    }
}
