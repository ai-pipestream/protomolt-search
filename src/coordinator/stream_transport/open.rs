//! Validated stream-open inputs and the per-shard fan-out setup.

use super::reader::StreamReader;
use super::*;
use crate::coordinator::request_entry::FanoutTerms;

type StreamInboundSender = mpsc::Sender<super::CopyDelivery>;

/// Validated inputs for opening a shard stream fan-out.
pub(crate) struct StreamOpen<'a> {
    request_id: &'a str,
    vector: &'a [f32],
    initial_floor: Option<f32>,
    candidate_depth: Option<u32>,
    /// The most rows, or parents of a collapse, that the caller keeps of all
    /// the shards send.
    keep_rows: Option<u32>,
    keep_parents: Option<u32>,
    /// What the shards are offered when the caller tells paused ones a bar.
    widen_together: Option<crate::pb::StreamWidenOffer>,
    collapse_parents: bool,
    filters: &'a RequestFilters,
    identity_limits: Option<crate::pb::StreamIdentityLimits>,
    inline_identities: bool,
    replica_failover: bool,
    /// Shards scanned on their replica from the start.
    on_replica: &'a [u32],
}

impl<'a> StreamOpen<'a> {
    pub(crate) fn new(
        request_id: &'a str,
        vector: &'a [f32],
        initial_floor: Option<f32>,
        candidate_depth: Option<u32>,
        collapse_parents: bool,
        filters: &'a RequestFilters,
        identity_limits: Option<crate::pb::StreamIdentityLimits>,
    ) -> Result<Self, Status> {
        if initial_floor.is_some_and(f32::is_nan) {
            return Err(Status::invalid_argument("initial_floor must not be NaN"));
        }
        if let Some(limits) = &identity_limits {
            crate::query_identity::validate_limits(limits)?;
        }
        Ok(Self {
            request_id,
            vector,
            initial_floor,
            candidate_depth,
            keep_rows: None,
            keep_parents: None,
            widen_together: None,
            collapse_parents,
            filters,
            identity_limits,
            inline_identities: false,
            replica_failover: false,
            on_replica: &[],
        })
    }

    /// Ask every shard to attach each row's identity to the batch that
    /// carries the row, so a row is whole the moment it arrives.
    pub(crate) fn with_inline_identities(mut self) -> Self {
        self.inline_identities = true;
        self
    }

    /// Tell every shard that the caller keeps no more than `rows` rows, and
    /// those that tie the last of them, or, of a collapse, `parents` parents.
    pub(crate) fn keeping(mut self, rows: Option<u32>, parents: Option<u32>) -> Self {
        self.keep_rows = rows;
        self.keep_parents = parents;
        self
    }

    /// Offer every shard to pause a walk that has not settled until the
    /// caller tells it a bar (`together.rs`).
    pub(crate) fn with_widen_together(
        mut self,
        offer: Option<crate::pb::StreamWidenOffer>,
    ) -> Self {
        self.widen_together = offer;
        self
    }

    /// Hold each shard's replica ready to answer for a primary that fails
    /// (`failover.rs`), for a consumer that asks for it on a failure.
    pub(crate) fn with_replica_failover(mut self) -> Self {
        self.replica_failover = true;
        self
    }

    /// Scan `shards` on their replica, their primary held ready in its
    /// place: the replica answered an earlier pass whose rows the fan-out
    /// keeps, and a row id means the same row on one copy only.
    pub(crate) fn on_replicas_of(mut self, shards: &'a [u32]) -> Self {
        self.on_replica = shards;
        self
    }

    fn start(
        &self,
        target: ReadTarget<'_>,
        read_context: Option<crate::pb::VectorReadContext>,
        as_of: Option<crate::pb::RowsAsOf>,
        floor_token: u64,
        asked: ShardAsk,
        allow_partial_results: bool,
    ) -> StreamSearchRequest {
        let filters = self.filters;
        StreamSearchRequest {
            payload: Some(stream_search_request::Payload::Start(StartStreamSearch {
                left_out: asked.left_out,
                ask_every_child: asked.every_child,
                vector_field: target.field.to_string(),
                embedding_model: target.model.to_string(),
                read_context,
                as_of,
                request_id: self.request_id.to_string(),
                vector: self.vector.to_vec(),
                initial_floor: self.initial_floor,
                candidate_depth: self.candidate_depth,
                keep_rows: self.keep_rows,
                keep_parents: self.keep_parents,
                widen_together: self.widen_together,
                enumerate_max_rows: filters.enumerate_max_rows,
                filter_strategy: filters.filter_strategy,
                enumerate_all: filters.enumerate_all,
                staged_selection: filters.staged_selection,
                patience_saturation_ppm: filters.patience_saturation_ppm,
                patience_hops: filters.patience_hops,
                floor_token,
                collapse_parents: self.collapse_parents,
                geo_filters: filters.geo.clone(),
                filter: asked.filter,
                identity_limits: self.identity_limits,
                floor_prune: filters.floor_prune,
                floor_k: filters.floor_k.or(self.candidate_depth),
                floor_share_ppm: asked.floor_share_ppm,
                rows_since: asked.rows_since,
                floor_greediness_ppm: filters.floor_greediness_ppm,
                floor_clamp_min: filters.floor_clamp_min,
                share_first_lambda: filters.share_first_lambda,
                share_first_spare: filters.share_first_spare,
                prune_floor: filters.prune_floor,
                max_opportunistic_hops: filters.max_opportunistic_hops,
                include_rerank_candidate: filters.include_rerank_candidate,
                inline_identities: self.inline_identities,
                allow_partial_results,
                exact_fp32_scan: filters.exact_fp32_scan,
                caller_timeout_ms: Some(asked.caller_timeout_ms),
            })),
        }
    }
}

/// The parts of a Start that differ from shard to shard.
struct ShardAsk {
    /// The nodes below the shard the request already goes on without.
    left_out: Vec<String>,
    /// Whether a relay asks its children whatever the filter rules out.
    every_child: bool,
    filter: Option<crate::pb::FilterExpr>,
    floor_share_ppm: Option<u32>,
    rows_since: Vec<u8>,
    /// How long the fan-out waits for the shard, from its open.
    caller_timeout_ms: u32,
}

/// The vector field every shard's Start names, and the model the query
/// vector came from.
#[derive(Clone, Copy)]
struct ReadTarget<'a> {
    field: &'a str,
    model: &'a str,
}

impl CoordinatorServiceImpl {
    fn read_target(&self) -> Result<ReadTarget<'_>, Status> {
        Ok(ReadTarget {
            field: self.vector_field()?,
            model: self.embedding_model()?,
        })
    }

    /// Open one `StreamSearch` per shard `mask` keeps: Start flows through
    /// a held sender that later carries floor raises or an authoritative
    /// Stop, and each stream gets a UDP token so both signals reach the
    /// shard first on the fast lossy lane and then on the gRPC stream.
    /// `mask` is the request's own skip set from `vector_scan_mask`; the
    /// open reads no knob. It also leaves out the shards the request has
    /// lost by now, so a caller that seeds its completion state from the
    /// same mask and lost set waits for exactly the shards opened here,
    /// unless the request loses a shard between the two reads: that shard
    /// has no reader and counts as late at the fan-out deadline.
    pub(crate) fn open_stream_context(
        &self,
        query: StreamOpen<'_>,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<StreamFanout, Status> {
        let n_nodes = self.node_addrs.len();
        if n_nodes == 0 {
            return Err(Status::failed_precondition("no shard nodes configured"));
        }
        self.check_vector_scan(query.filters, query.collapse_parents)?;
        let admission = self.vector_read_barrier(mask)?;
        check_open_mask(n_nodes, self.scoped_vector_scan(), mask)?;
        let terms = self.fanout_terms();
        let receipt_by = terms.deadline();
        let udp_socket = self.floor_socket().cloned();
        let (merged_tx, merged_rx) = mpsc::channel(4 * n_nodes);
        let mut floor_txs = Vec::with_capacity(n_nodes);
        let mut udp_lanes = Vec::with_capacity(n_nodes);
        let mut readers = tokio::task::JoinSet::new();
        let mut reader_aborts = Vec::with_capacity(n_nodes);
        let mut failovers = Vec::with_capacity(n_nodes);
        let shards = ShardOpen {
            query: &query,
            mask,
            admission: admission.as_ref(),
            floor_shares: self.shard_floor_share_ppms(query.filters, mask),
            merged: &merged_tx,
            terms: &terms,
            receipt_by,
        };
        for shard in 0..n_nodes {
            if mask.is_some_and(|m| m.skipped[shard]) || self.shard_lost(shard) {
                floor_txs.push(None);
                udp_lanes.push(None);
                reader_aborts.push(None);
                failovers.push(None);
                continue;
            }
            let opened = self.open_shard(shard, &shards)?;
            floor_txs.push(Some(opened.requests));
            udp_lanes.push(opened.lane);
            failovers.push(opened.failover);
            reader_aborts.push(Some(readers.spawn(opened.reader.run())));
        }
        #[cfg(test)]
        super::open_hooks::record_opened(
            query.request_id,
            floor_txs.iter().map(Option::is_some).collect(),
        );
        Ok(StreamFanout {
            admission,
            receipt_by,
            readers,
            reader_aborts,
            merged_rx,
            floor_txs,
            udp_lanes,
            udp_socket,
            udp_key: self.udp_hmac_key.clone(),
            udp_seq: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            scope: self.request_scope.clone(),
            races: (0..n_nodes).map(|_| None).collect(),
            copies: vec![Default::default(); n_nodes],
            held: self.result_memory.hold(),
            failovers,
            broke_after_scan: None,
        })
    }
}

/// What every shard's stream of one fan-out opens with.
struct ShardOpen<'a, 'q> {
    query: &'a StreamOpen<'q>,
    mask: Option<&'a crate::placement::ShardMask>,
    admission: Option<&'a Arc<crate::vector_read::VectorReadBarrier>>,
    floor_shares: Vec<Option<u32>>,
    merged: &'a StreamInboundSender,
    terms: &'a FanoutTerms,
    receipt_by: tokio::time::Instant,
}

/// One shard's opened stream, before its reader runs.
struct OpenedShard {
    requests: mpsc::Sender<StreamSearchRequest>,
    lane: Option<(u64, std::net::SocketAddr)>,
    reader: StreamReader,
    failover: Option<super::failover::StreamFailover>,
}

impl CoordinatorServiceImpl {
    /// Open `shard`'s stream at its primary, its Start queued, and hold its
    /// replica ready when the open asks for one; the other way round for a
    /// shard scanned on its replica. A scoped scan stays with the copies
    /// its barrier admitted.
    fn open_shard(&self, shard: usize, open: &ShardOpen<'_, '_>) -> Result<OpenedShard, Status> {
        let query = open.query;
        let read_context = open
            .admission
            .map(|barrier| barrier.context(shard))
            .transpose()?;
        let start = |token: u64| {
            Ok::<_, Status>(query.start(
                self.read_target()?,
                read_context.clone(),
                self.pinned_rows(shard),
                token,
                ShardAsk {
                    left_out: self.left_out(shard),
                    every_child: self.asks_every_shard,
                    filter: Self::shard_filter_tree(query.filters, open.mask, shard),
                    floor_share_ppm: open.floor_shares.get(shard).copied().flatten(),
                    rows_since: query.filters.rows_since_of(shard),
                    caller_timeout_ms: millis_until(open.receipt_by),
                },
                open.terms.allows_partial(),
            ))
        };
        let primary = self.node_addrs[shard].as_str();
        let replica = (self.replica_addrs.get(shard).and_then(Option::as_deref))
            .filter(|_| query.replica_failover && open.admission.is_none());
        let (addr, other) = match replica {
            Some(replica) if query.on_replica.contains(&(shard as u32)) => (replica, Some(primary)),
            None if query.on_replica.contains(&(shard as u32)) => {
                return Err(Status::internal(format!(
                    "shard {shard} has no replica to scan, though one answered an earlier pass"
                )));
            }
            replica => (primary, replica),
        };
        let reads = (open.merged, open.terms, open.receipt_by);
        let failover = other
            .map(|other| self.stream_failover((addr, other), start(0)?, reads))
            .transpose()?;
        let lane = self.floor_target(addr).map(fresh_lane);
        let (requests, requests_rx) = mpsc::channel(64);
        requests
            .try_send(start(lane_token(lane))?)
            .expect("fresh channel accepts the Start message");
        let reader = StreamReader {
            tag: super::CopyTag::first(shard),
            addr: addr.to_string(),
            client: self.node_client(addr)?,
            requests: requests_rx,
            merged: open.merged.clone(),
            admission: open.admission.cloned(),
            terms: open.terms.clone(),
            receipt_by: open.receipt_by,
        };
        Ok(OpenedShard {
            requests,
            lane,
            reader,
            failover,
        })
    }
}

/// A stream's own floor lane to `target`, under a token no other has.
pub(super) fn fresh_lane(target: std::net::SocketAddr) -> (u64, std::net::SocketAddr) {
    (floor_token(), target)
}

/// The token a Start names for its floor lane; 0 without one.
pub(super) fn lane_token(lane: Option<(u64, std::net::SocketAddr)>) -> u64 {
    lane.map_or(0, |(token, _)| token)
}

/// Refuse a skip mask the open cannot follow: any mask on a scoped scan,
/// whose read barrier opens only once every shard the request has not
/// lost admits, so a skipped shard would hold the opened ones forever;
/// and a mask over another number of shards than the fan-out's.
pub(in crate::coordinator) fn check_open_mask(
    n_nodes: usize,
    scoped: bool,
    mask: Option<&crate::placement::ShardMask>,
) -> Result<(), Status> {
    let Some(mask) = mask else {
        return Ok(());
    };
    if scoped {
        return Err(Status::internal("a scoped vector scan takes no skip mask"));
    }
    let (skipped, implied) = (mask.skipped.len(), mask.implied.len());
    if skipped != n_nodes || implied != n_nodes {
        return Err(Status::internal(format!(
            "a skip mask with {skipped} skip flags and {implied} implied-clause lists \
             for a fan-out over {n_nodes} shards"
        )));
    }
    Ok(())
}

/// The whole milliseconds from now until `at`, at least 1.
pub(super) fn millis_until(at: tokio::time::Instant) -> u32 {
    let left = at.saturating_duration_since(tokio::time::Instant::now());
    let max = u128::from(crate::query_status::MAX_TIMEOUT_MS);
    left.as_millis().clamp(1, max) as u32
}
