//! Search results, streaming batches and summaries, and regime counters.

use super::FilterRegime;

/// Per-part execution counts across vector-bearing parts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartCounts {
    pub total: u32,
    pub skipped: u32,
    pub walked: u32,
    pub enumerated: u32,
    pub scanned: u32,
    pub staged: u32,
    /// The most candidates a graph walk kept for one query, over the parts
    /// walked; 0 when no graph was.
    pub widest_beam: u32,
    /// The most often a graph walk doubled its beam because it had not
    /// settled, over the parts walked.
    pub beam_doublings: u32,
    /// How often a graph walk set out again from the graph's entry, summed
    /// over the queries and parts walked.
    pub entry_restarts: u32,
}

impl PartCounts {
    pub fn add(&mut self, other: Self) {
        self.total = self.total.saturating_add(other.total);
        self.skipped = self.skipped.saturating_add(other.skipped);
        self.walked = self.walked.saturating_add(other.walked);
        self.enumerated = self.enumerated.saturating_add(other.enumerated);
        self.scanned = self.scanned.saturating_add(other.scanned);
        self.staged = self.staged.saturating_add(other.staged);
        self.widest_beam = self.widest_beam.max(other.widest_beam);
        self.beam_doublings = self.beam_doublings.max(other.beam_doublings);
        self.entry_restarts = self.entry_restarts.saturating_add(other.entry_restarts);
    }
}

/// Row-major native search results. Negative slots and negative-infinity
/// scores are padding when a supplied floor admits fewer than `k` rows.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorSearchResults {
    pub scores: Vec<f32>,
    pub slots: Vec<i64>,
    pub query_count: usize,
    pub result_count: usize,
    /// Per-part execution breakdown across searched parts.
    pub parts: PartCounts,
    /// How the filtered queries were answered; all zero for a provider
    /// with one way to filter.
    pub regimes: FilterRegimeCounts,
    /// Rows scored by enumeration across unlinked HNSW parts (tail, frozen
    /// tail, or sealed segments below `MIN_GRAPH_ROWS`).
    pub tail_enumerated_rows: u64,
    /// Layer-0 graph walks that ended early via patience saturation.
    pub patience_stopped: u32,
    /// Layer-0 graph walks that pruned candidates via the active score floor.
    pub floor_pruned: u32,
    /// Rows the graph walks scored, summed over queries and parts; zero for
    /// a provider without a walk.
    pub graph_rows_scored: u64,
    /// One list per query of the opportunistic `(slot, score)` rows, best
    /// first: rows a walk found past its deterministic end
    /// (`VectorSearchOptions::opportunistic_hops`), none of them among the
    /// query's deterministic rows. A list is empty when the walk did not go
    /// past that end, and every list is empty for a provider without a walk.
    pub opportunistic: Vec<Vec<(i64, f32)>>,
}

impl VectorSearchResults {
    pub fn scores_for_query(&self, query: usize) -> &[f32] {
        &self.scores[query * self.result_count..(query + 1) * self.result_count]
    }

    pub fn opportunistic_for_query(&self, query: usize) -> &[(i64, f32)] {
        &self.opportunistic[query]
    }

    pub fn slots_for_query(&self, query: usize) -> &[i64] {
        &self.slots[query * self.result_count..(query + 1) * self.result_count]
    }

    /// Compatibility spelling for the old engine result type. Kept local to
    /// the generic wrapper while callers migrate to `slots_for_query`.
    pub fn indices_for_query(&self, query: usize) -> &[i64] {
        self.slots_for_query(query)
    }
}

/// One provider emission batch.
#[derive(Debug, Clone, Copy)]
pub struct VectorStreamBatch<'a> {
    pub query_index: usize,
    pub block_base: usize,
    pub scores: &'a [f32],
    pub slots: &'a [i64],
    /// The rows were scored past the end of the walk's deterministic walk
    /// (`VectorSearchOptions::opportunistic_hops`): they are reported apart
    /// from the deterministic rows and never count in a local floor.
    pub opportunistic: bool,
}

/// Control returned to a streaming provider.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum VectorStreamControl {
    Continue,
    RaiseFloor(f32),
    Stop,
}

/// Why a streaming provider ended its traversal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VectorStreamEndReason {
    #[default]
    Unspecified,
    /// Every allowed row or logical chunk was evaluated.
    Exhausted,
    /// Approximate graph walk converged naturally (beam frontier exhausted or
    /// patience saturated).
    WalkConverged,
    /// Approximate graph walk stopped because remaining candidates fell below
    /// the active score floor.
    FloorPruned,
    /// Scan was abandoned (`StopStreamSearch`, UDP `CANCEL`, or closed stream);
    /// `completed` is `false`.
    Abandoned,
}

impl VectorStreamEndReason {
    const fn rank(self) -> u8 {
        match self {
            Self::Unspecified => 0,
            Self::Exhausted => 1,
            Self::WalkConverged => 2,
            Self::FloorPruned => 3,
            Self::Abandoned => 4,
        }
    }

    /// Combine end reasons across segments or relay children, keeping the most
    /// specific termination cause.
    #[inline]
    pub const fn merge(self, other: Self) -> Self {
        if other.rank() > self.rank() {
            other
        } else {
            self
        }
    }

    #[inline]
    pub const fn to_proto(self) -> i32 {
        match self {
            Self::Unspecified => crate::pb::StreamEndReason::Unspecified as i32,
            Self::Exhausted => crate::pb::StreamEndReason::Exhausted as i32,
            Self::WalkConverged => crate::pb::StreamEndReason::WalkConverged as i32,
            Self::FloorPruned => crate::pb::StreamEndReason::FloorPruned as i32,
            Self::Abandoned => crate::pb::StreamEndReason::Abandoned as i32,
        }
    }

    #[inline]
    pub fn from_proto(raw: i32) -> Self {
        match crate::pb::StreamEndReason::try_from(raw) {
            Ok(crate::pb::StreamEndReason::Exhausted) => Self::Exhausted,
            Ok(crate::pb::StreamEndReason::WalkConverged) => Self::WalkConverged,
            Ok(crate::pb::StreamEndReason::FloorPruned) => Self::FloorPruned,
            Ok(crate::pb::StreamEndReason::Abandoned) => Self::Abandoned,
            _ => Self::Unspecified,
        }
    }
}

/// Terminal provider-native streaming summary.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VectorStreamSummary {
    pub query_count: usize,
    pub emitted: usize,
    pub units_scanned: usize,
    /// Rows a kernel read in full to the end of the scan, as
    /// `ScanStats::bytes_scanned` counts them: masked-out blocks are not
    /// read. Zero for a walk, and for a scan that was stopped.
    pub rows_scanned: usize,
    pub completed: bool,
    pub end_reason: VectorStreamEndReason,
    /// Per-part execution breakdown across searched parts.
    pub parts: PartCounts,
    /// How the filtered queries of this stream were answered; all zero for
    /// a provider with one way to filter.
    pub regimes: FilterRegimeCounts,
    /// Rows scored by enumeration across unlinked HNSW parts (tail, frozen
    /// tail, or sealed segments below `MIN_GRAPH_ROWS`).
    pub tail_enumerated_rows: u64,
    /// Layer-0 graph walks that ended early via patience saturation.
    pub patience_stopped: u32,
    /// Layer-0 graph walks that pruned candidates via the active score floor.
    pub floor_pruned: u32,
    /// The `floor_k`-th best exact score a single-query pruning walk scored
    /// at or above its prune floor, whatever the live floor let out; `None`
    /// for exhaustive scans and when fewer rows were scored. A segmented
    /// shard raises its later segments' prune floor with it.
    pub local_kth: Option<f32>,
}

/// Filtered searches by the regime that answered them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FilterRegimeCounts {
    pub enumerate: u32,
    pub filter_aware: u32,
    pub plain: u32,
    /// Subset of `enumerate`: filter-aware walks handed over once their
    /// visit budget was spent.
    pub budget_handoffs: u32,
}

impl FilterRegimeCounts {
    pub fn count(&mut self, regime: FilterRegime) {
        let slot = match regime {
            FilterRegime::Enumerate => &mut self.enumerate,
            FilterRegime::FilterAware => &mut self.filter_aware,
            FilterRegime::Plain => &mut self.plain,
        };
        *slot = slot.saturating_add(1);
    }

    pub fn count_budget_handoff(&mut self) {
        self.enumerate = self.enumerate.saturating_add(1);
        self.budget_handoffs = self.budget_handoffs.saturating_add(1);
    }

    pub fn add(&mut self, other: FilterRegimeCounts) {
        self.enumerate = self.enumerate.saturating_add(other.enumerate);
        self.filter_aware = self.filter_aware.saturating_add(other.filter_aware);
        self.plain = self.plain.saturating_add(other.plain);
        self.budget_handoffs = self.budget_handoffs.saturating_add(other.budget_handoffs);
    }

    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// The wire form, `None` when nothing was counted.
    pub fn to_proto(self) -> Option<crate::pb::DenseFilterRegimes> {
        (!self.is_empty()).then_some(crate::pb::DenseFilterRegimes {
            enumerate: self.enumerate,
            filter_aware: self.filter_aware,
            plain: self.plain,
            budget_handoffs: self.budget_handoffs,
        })
    }

    pub fn from_proto(regimes: Option<&crate::pb::DenseFilterRegimes>) -> Self {
        regimes.map_or_else(Self::default, |r| Self {
            enumerate: r.enumerate,
            filter_aware: r.filter_aware,
            plain: r.plain,
            budget_handoffs: r.budget_handoffs,
        })
    }
}
