//! Shared streaming lifecycle with separate row and parent collectors.

mod capped;
mod collect;
mod finish;
mod seeded;
mod takeover;
mod widen;

use seeded::KnownCopies;
use takeover::Pass;

use super::stream_collapse::ParentCollector;
use super::stream_search::RowCollector;
use super::stream_transport::{widen_offer, Together};
use super::*;
use crate::pb::QueryStatus;

/// What a run keeps of the rows its shards send.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Collect {
    /// The best `k` rows.
    Rows,
    /// The best `k` rows without their identities, for the leg of a fusion:
    /// a fused hit takes its identity from its row later. A `tie_complete`
    /// leg has every row that ties the `k`-th too.
    Leg { tie_complete: bool },
    /// The best `k` parents.
    Parents,
}

impl Collect {
    /// Parents for a request that collapses, rows for one that does not.
    pub(super) fn parents_if(collapse: bool) -> Self {
        if collapse {
            Self::Parents
        } else {
            Self::Rows
        }
    }

    pub(super) fn parents(self) -> bool {
        self == Self::Parents
    }
}

#[derive(Clone, Copy)]
pub(super) struct StreamQuery<'a> {
    pub request_id: &'a str,
    pub vector: &'a [f32],
    pub k: u32,
    pub initial_floor: Option<f32>,
    pub filters: &'a RequestFilters,
    pub collect: Collect,
}

pub(super) struct StreamRunResult {
    pub hits: Vec<ScoredHit>,
    /// See `StreamFanoutResult::opportunistic`.
    pub opportunistic: Vec<ScoredHit>,
    /// The shard each of `hits` came from; empty for a collapse stream.
    pub shards: Vec<u32>,
    pub groups: Vec<ParentGroup>,
    pub chunk_floor: f32,
    pub summaries: Vec<StreamSearchSummary>,
    pub floors_sent: u64,
    pub shards_floor_pruned: u32,
    /// Whether every consulted shard's summary answered `parents_colocated`.
    pub parents_colocated: bool,
    /// The shards the request's placement mask skipped, as the stream
    /// opened and the completion state waited by them; `None` when nothing
    /// was masked.
    pub skipped: Option<Vec<bool>>,
    /// The cap of a `SEEDED_CAP` seed pass.
    pub seeded_cap: Option<f32>,
    /// Whether the fan-out that pruned under it was dropped and this one
    /// ran as `LOCAL_ONLY`.
    pub seeded_cap_dropped: bool,
    /// Whether the rows stand on a second run, under a lower cap.
    pub seeded_cap_lowered: bool,
}

impl StreamRunResult {
    fn empty() -> Self {
        Self {
            hits: Vec::new(),
            opportunistic: Vec::new(),
            shards: Vec::new(),
            groups: Vec::new(),
            chunk_floor: f32::NEG_INFINITY,
            summaries: Vec::new(),
            floors_sent: 0,
            shards_floor_pruned: 0,
            parents_colocated: false,
            skipped: None,
            seeded_cap: None,
            seeded_cap_dropped: false,
            seeded_cap_lowered: false,
        }
    }
}

pub(super) struct BatchUpdate {
    pub full: bool,
    pub kth: Option<f32>,
}

enum StreamCollector {
    Rows(RowCollector),
    Parents(ParentCollector),
}

impl StreamCollector {
    fn new(k: u32, collect: Collect) -> Self {
        match collect {
            Collect::Rows => Self::Rows(RowCollector::new(k, true)),
            Collect::Leg { tie_complete } => Self::Rows(RowCollector::leg(k, tie_complete)),
            Collect::Parents => Self::Parents(ParentCollector::new(k, true)),
        }
    }

    fn batch(
        &mut self,
        shard: usize,
        batch: crate::pb::StreamSearchBatch,
        k: u32,
    ) -> Result<BatchUpdate, Status> {
        match self {
            Self::Rows(rows) => rows.batch(shard, batch),
            Self::Parents(parents) => parents.batch(shard, batch, k),
        }
    }

    fn identity_bytes(&self) -> usize {
        match self {
            Self::Rows(rows) => rows.identity_bytes(),
            Self::Parents(parents) => parents.identity_bytes(),
        }
    }

    /// Take every row of `shard` out, for a failover to its other copy.
    fn take_shard(&mut self, shard: usize) -> Stash {
        match self {
            Self::Rows(rows) => Stash::Rows(rows.take_shard(shard)),
            Self::Parents(parents) => Stash::Parents(parents.take_shard(shard)),
        }
    }

    /// How many hits, or parents of a collapse, score at least `floor`.
    fn hits_from(&self, floor: f32) -> usize {
        match self {
            Self::Rows(rows) => rows.hits_from(floor),
            Self::Parents(parents) => parents.hits_from(floor),
        }
    }

    /// Put back what [`Self::take_shard`] took.
    fn restore(&mut self, stash: Stash) -> Result<(), Status> {
        match (self, stash) {
            (Self::Rows(rows), Stash::Rows(held)) => rows.restore(held),
            (Self::Parents(parents), Stash::Parents(held)) => parents.restore(held),
            _ => Err(Status::internal(
                "a stash restored into another kind of collector",
            )),
        }
    }

    fn publish(&mut self, coordinator: &CoordinatorServiceImpl, fingerprint: &str) {
        if coordinator.query_progress.is_none() {
            return;
        }
        if let Self::Rows(rows) = self {
            coordinator.publish_progress(
                crate::pb::QueryStreamPhase::Dense,
                rows.snapshot(),
                fingerprint.to_string(),
            );
        }
    }
}

/// A failed-over shard's rows from the copy that failed, set aside: each
/// copy numbers its rows on its own, so the answer takes the shard's rows
/// from one copy only.
enum Stash {
    Rows(Vec<super::stream_search::HeldRow>),
    Parents(Vec<super::stream_collapse::HeldChunk>),
}

impl Stash {
    fn is_empty(&self) -> bool {
        match self {
            Self::Rows(rows) => rows.is_empty(),
            Self::Parents(chunks) => chunks.is_empty(),
        }
    }
}

/// The summary that stands in for a shard with no certificate of its own:
/// SUCCESS for one the filter ruled out, WARN for one the query went on
/// without although the answer keeps rows of it, FAILED for one with no
/// row in the answer.
fn stand_in_summary(status: QueryStatus) -> StreamSearchSummary {
    StreamSearchSummary {
        status: status as i32,
        end_reason: if status == QueryStatus::Success {
            0
        } else {
            crate::pb::StreamEndReason::Abandoned as i32
        },
        ..Default::default()
    }
}

struct StreamCompletion {
    summaries: Vec<Option<StreamSearchSummary>>,
    terminal: Vec<Option<StreamSearchSummary>>,
    /// Shards this fan-out went on without: the error each was given up
    /// for, and how long it had been given.
    lost: Vec<Option<(Status, Duration)>>,
    /// Shards whose other copy the fan-out asked after a failure, with the
    /// error of the copy that answered until then: the primary, or a
    /// replica that answered the seed pass or won a race.
    failed_over: Vec<Option<Status>>,
    /// Shards whose replica answers for them.
    by_replica: Vec<bool>,
    /// Per failed-over shard, the failed copy's rows set aside until the
    /// other copy sends anything, with what `pruned_with` says without them.
    stashed: Vec<Option<(Stash, bool)>>,
    /// Per shard, whether rows of a copy that no longer answers for it had
    /// already raised a floor the other shards pruned under: without them
    /// the answer may be short.
    pruned_with: Vec<bool>,
    /// Per shard, the error of a replica that failed while racing its
    /// primary, here or in a run dropped before this one, weighed with the
    /// primary's own failure, should it fail. It is not asked again.
    replica_error: Vec<Option<Status>>,
    /// Shards whose answering copy has sent a message.
    heard: Vec<bool>,
    /// Shards the fan-out asked.
    asked: Vec<bool>,
    remaining: usize,
    last_floor: f32,
    /// The highest floor the shards have not been told, and how many batches
    /// have raised it since they last were.
    unshared: Option<(f32, usize)>,
    floors_sent: u64,
    colocation: crate::colocation::FleetColocation,
    skipped: Option<Vec<bool>>,
}

impl StreamCompletion {
    /// `left_out` says why a shard is not asked: the filter ruled it out
    /// (SUCCESS), or the request already goes on without it (FAILED). Only
    /// the first is left out of the colocation fold: a shard the request
    /// lost answers nothing, so the fold stays unproven.
    fn new(
        n_nodes: usize,
        left_out: impl Fn(usize) -> Option<QueryStatus>,
        initial_floor: Option<f32>,
    ) -> Self {
        let mut summaries = vec![None; n_nodes];
        let mut asked = vec![true; n_nodes];
        let mut ruled_out = vec![false; n_nodes];
        for (shard, summary) in summaries.iter_mut().enumerate() {
            if let Some(status) = left_out(shard) {
                *summary = Some(stand_in_summary(status));
                asked[shard] = false;
                ruled_out[shard] = status == QueryStatus::Success;
            }
        }
        Self {
            terminal: summaries.clone(),
            summaries,
            lost: vec![None; n_nodes],
            failed_over: vec![None; n_nodes],
            by_replica: vec![false; n_nodes],
            stashed: (0..n_nodes).map(|_| None).collect(),
            pruned_with: vec![false; n_nodes],
            replica_error: vec![None; n_nodes],
            heard: vec![false; n_nodes],
            remaining: asked.iter().filter(|asked| **asked).count(),
            asked,
            last_floor: initial_floor.unwrap_or(f32::NEG_INFINITY),
            unshared: None,
            floors_sent: 0,
            colocation: crate::colocation::FleetColocation::new(n_nodes, Some(&ruled_out)),
            skipped: None,
        }
    }

    /// The shards the fan-out opens on their replica, and those whose
    /// replica is not asked.
    fn asking(mut self, copies: &KnownCopies) -> Self {
        for shard in &copies.on_replica {
            self.by_replica[*shard as usize] = true;
        }
        for (shard, error) in &copies.replica_failed {
            self.replica_error[*shard] = Some(error.clone());
        }
        self
    }

    /// Keep the skip set the fan-out opens by, for the evidence.
    fn opened_by(mut self, mask: Option<&crate::placement::ShardMask>) -> Self {
        self.skipped = mask.map(|mask| mask.skipped.clone());
        self
    }

    /// The certificates a shard's stream may still follow: a stream that
    /// ends at its summary, or a row stream that ends at its identity
    /// exchange.
    fn open_shards(&self, ends_at_summary: bool) -> &[Option<StreamSearchSummary>] {
        if ends_at_summary {
            &self.summaries
        } else {
            &self.terminal
        }
    }

    /// The floor to broadcast after a batch, when the batch raised it.
    fn batch(&mut self, update: BatchUpdate) -> Option<f32> {
        if !update.full {
            return None;
        }
        // Vector scores are signed; clamping to zero would lose hits.
        let floor = update.kth?.next_down();
        if floor <= self.last_floor {
            return None;
        }
        self.last_floor = floor;
        self.floors_sent += 1;
        Some(floor)
    }

    /// Hold `floor` back while more batches wait to be read, which may raise
    /// it again: telling every shard costs more than reading a batch. After
    /// as many raises as there are shards it goes out regardless. The floor
    /// to broadcast now, if any.
    fn hold(&mut self, floor: Option<f32>, more_wait: bool) -> Option<f32> {
        if let Some(floor) = floor {
            let raises = self.unshared.map_or(0, |(_, raises)| raises);
            // The floor held so far goes out only as part of this one.
            self.floors_sent -= u64::from(raises > 0);
            self.unshared = Some((floor, raises + 1));
        }
        let (_, raises) = self.unshared?;
        if more_wait && raises < self.summaries.len() {
            return None;
        }
        self.release()
    }

    /// The floor held back, which is broadcast now.
    fn release(&mut self) -> Option<f32> {
        self.unshared.take().map(|(floor, _)| floor)
    }

    fn completed(&mut self, shard: usize, summary: StreamSearchSummary) {
        self.colocation.answer(shard, summary.parents_colocated);
        self.summaries[shard] = Some(summary);
        self.remaining -= 1;
    }

    /// Whether the shard is still expected to finish its scan.
    fn scanning(&self, shard: usize) -> bool {
        self.summaries[shard].is_none() && self.lost[shard].is_none()
    }

    /// Go on without a shard whose scan had not finished.
    fn lose(&mut self, shard: usize, error: Status, elapsed: Duration) {
        self.lost[shard] = Some((error, elapsed));
        self.remaining -= 1;
    }

    /// `rows_kept` counts, per shard, the rows the answer keeps from a
    /// shard the fan-out went on without.
    fn finish(self, mut result: StreamRunResult, rows_kept: &[usize]) -> StreamRunResult {
        result.summaries = self
            .summaries
            .into_iter()
            .zip(rows_kept)
            .map(|(summary, kept)| {
                summary.unwrap_or_else(|| {
                    stand_in_summary(if *kept == 0 {
                        QueryStatus::Failed
                    } else {
                        QueryStatus::Warn
                    })
                })
            })
            .collect();
        result.shards_floor_pruned = count_shards_floor_pruned(&result.summaries);
        result.floors_sent = self.floors_sent;
        result.parents_colocated = self.colocation.proven();
        result.skipped = self.skipped;
        result
    }
}

struct StreamRun<'a> {
    query: StreamQuery<'a>,
    fanout: StreamFanout,
    collector: StreamCollector,
    completion: StreamCompletion,
    together: Together,
    known: FilterKnown,
    identity_limits: Option<crate::pb::StreamIdentityLimits>,
    scoring_fingerprint: Option<String>,
    started: std::time::Instant,
}

impl StreamQuery<'_> {
    /// The rerank candidates of the answer's hits are resolved after the
    /// scan, in an exchange of its own. Identities travel with the rows. The
    /// exchange may be as large as the message the answer goes out in, so no
    /// answer that fits one is refused here.
    fn identity_limits(&self, timeout_ms: u32) -> Option<crate::pb::StreamIdentityLimits> {
        let limits = || crate::pb::StreamIdentityLimits {
            max_rows: self.k.min(crate::query_identity::MAX_SELECTED_ROWS),
            max_response_bytes: crate::query_identity::MAX_RESPONSE_BYTES,
            timeout_ms,
        };
        self.filters.include_rerank_candidate.then(limits)
    }

    fn open_context(&self, timeout_ms: u32) -> Result<StreamOpen<'_>, Status> {
        let open = StreamOpen::new(
            self.request_id,
            self.vector,
            self.initial_floor,
            Some(self.k),
            self.collect.parents(),
            self.filters,
            self.identity_limits(timeout_ms),
        )?
        .with_replica_failover();
        let keep = Some(self.k);
        Ok(match self.collect {
            Collect::Rows => open.with_inline_identities().keeping(keep, None),
            Collect::Leg { .. } => open.keeping(keep, None),
            Collect::Parents => open.with_inline_identities().keeping(None, keep),
        })
    }
}

impl CoordinatorServiceImpl {
    pub(super) async fn run_stream_query(
        &self,
        query: StreamQuery<'_>,
    ) -> Result<StreamRunResult, Status> {
        self.check_vector_scan(query.filters, query.collect.parents())?;
        if self.scoped_vector_scan() && self.query_read_versions.is_none() {
            let (pinned, _) = self.pin_read_versions().await?;
            return Box::pin(pinned.run_stream_query(query)).await;
        }
        self.validate_stream_query(query)?;
        if query.k == 0 {
            return Ok(StreamRunResult::empty());
        }
        self.ensure_shard_vector_rows().await?;
        if let Some(filters) = self.capped_together(query) {
            return self.run_capped(query, &filters).await;
        }
        let Some(seed) = self.stream_seed(query).await? else {
            return self.run_unseeded(query, &KnownCopies::of(self)).await;
        };
        self.run_seeded(query, seed).await
    }

    /// Run `query` without a seed pass. It runs once more, of the copies
    /// that answered, when a copy broke after its rows had raised the floor
    /// and left the answer short, and when one broke after its scan: no
    /// floor of a dropped row prunes that pass.
    async fn run_unseeded(
        &self,
        query: StreamQuery<'_>,
        known: &KnownCopies,
    ) -> Result<StreamRunResult, Status> {
        let mask = self.stream_mask(query);
        let run = self.start_stream_run(query, mask.as_ref(), known)?;
        let whole = |run: &mut StreamRun<'_>| Ok(run.short_by_dropped_rows().is_none());
        let known = match self.pass(run, whole).await? {
            Pass::Answered(result) => return Ok(*result),
            Pass::Dropped(known) => known,
        };
        let mask = self.stream_mask(query);
        let mut run = self.start_stream_run(query, mask.as_ref(), &known)?;
        match run.collect(self).await {
            Ok(()) => run.finish(self).await,
            Err(status) => Err(run.end(status)),
        }
    }

    /// [`Self::run_stream_query`] for a caller that can use only an answer
    /// every asked shard has its part in, over the shards of the caller's
    /// `mask`. A run that loses a shard is dropped: the request is told of
    /// the loss, and `None` says to ask again.
    pub(super) async fn run_whole_stream(
        &self,
        query: StreamQuery<'_>,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<Option<StreamRunResult>, Status> {
        self.validate_stream_query(query)?;
        let mut run = self.start_stream_run(query, mask, &KnownCopies::of(self))?;
        if let Err(status) = run.collect(self).await {
            return Err(run.end(status));
        }
        if run.completion.lost.iter().any(Option::is_some) {
            run.drop_answer(self);
            return Ok(None);
        }
        run.finish(self).await.map(Some)
    }

    /// One run's one reading of `shard_pruning`: the open, the completion
    /// state and the evidence all take this mask.
    fn stream_mask(&self, query: StreamQuery<'_>) -> Option<crate::placement::ShardMask> {
        #[cfg(test)]
        open_hooks::reach(query.request_id, open_hooks::Point::BeforeMask);
        let mask = self.vector_scan_mask(query.filters.tree.as_ref());
        #[cfg(test)]
        open_hooks::reach(query.request_id, open_hooks::Point::AfterMask);
        mask
    }

    /// Open the streams of one run of `query` to the shards `mask` keeps.
    /// `copies` says which shards are asked through their replica first, and
    /// whose replica is not asked.
    fn start_stream_run<'q>(
        &self,
        query: StreamQuery<'q>,
        mask: Option<&crate::placement::ShardMask>,
        copies: &KnownCopies,
    ) -> Result<StreamRun<'q>, Status> {
        let timeout_ms = self.identity_window_ms();
        let open = query
            .open_context(timeout_ms)?
            .on_replicas_of(&copies.on_replica);
        // The completion state indexes the mask before the open would
        // check it.
        super::stream_transport::check_open_mask(
            self.node_addrs.len(),
            self.scoped_vector_scan(),
            mask,
        )?;
        let known = Self::filter_known(query.filters, mask);
        let completion = StreamCompletion::new(
            self.node_addrs.len(),
            |shard| {
                if mask.is_some_and(|mask| mask.skipped[shard]) {
                    Some(QueryStatus::Success)
                } else {
                    self.shard_lost(shard).then_some(QueryStatus::Failed)
                }
            },
            query.initial_floor,
        )
        .asking(copies)
        .opened_by(mask);
        let widens = query.widens_together(completion.remaining);
        let offer = widens.then(|| widen_offer(query.k, timeout_ms, query.filters.first_depth));
        let open = open.with_widen_together(offer);
        let fanout = self.open_stream_context(open, mask)?;
        Ok(StreamRun {
            query,
            fanout,
            collector: StreamCollector::new(query.k, query.collect),
            completion,
            together: Together::new(self.node_addrs.len(), offer.as_ref()),
            known,
            identity_limits: query.identity_limits(timeout_ms),
            scoring_fingerprint: None,
            started: std::time::Instant::now(),
        })
    }

    fn validate_stream_query(&self, query: StreamQuery<'_>) -> Result<(), Status> {
        if self.node_addrs.is_empty() {
            return Err(Status::failed_precondition("no shard nodes configured"));
        }
        if query.initial_floor.is_some_and(f32::is_nan) {
            return Err(Status::invalid_argument("initial_floor must not be NaN"));
        }
        if query.k == 0 && self.scoped_vector_scan() {
            return Err(Status::invalid_argument(
                "a scoped vector scan requires positive k",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "stream_run_tests.rs"]
mod tests;

#[cfg(test)]
mod kept_row_tests;
