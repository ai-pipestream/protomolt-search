//! Vector shard dispatch, hedging, and top-k merging.

mod dispatch;
mod hedge;

use std::sync::atomic::{AtomicU32, AtomicU8};

use super::*;
pub(super) use hedge::run_shard_with_hedge;

/// Which of a shard's two copies an attempt asks.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Leg {
    Primary = 1,
    Replica = 2,
}

impl Leg {
    fn other(self) -> Self {
        match self {
            Self::Primary => Self::Replica,
            Self::Replica => Self::Primary,
        }
    }
}

/// Which of one shard's copies raised the global floor in a pass.
#[derive(Default)]
pub(super) struct RaisedBy(AtomicU8);

impl RaisedBy {
    fn note(&self, leg: Leg) {
        self.0.fetch_or(leg as u8, AtomicOrdering::Release);
    }

    fn by(&self, leg: Leg) -> bool {
        self.0.load(AtomicOrdering::Acquire) & leg as u8 != 0
    }
}

/// Everything one shard-stream attempt needs, cheap to clone per attempt
/// (a hedged retry is just a second attempt with the same context).
#[derive(Clone)]
pub(super) struct ShardQueryCtx {
    pub(super) admission: Option<Arc<crate::vector_read::VectorReadBarrier>>,
    pub(super) request_id: Arc<str>,
    pub(super) vector: Arc<Vec<f32>>,
    pub(super) k: u32,
    pub(super) tie_complete: bool,
    /// Collapse-by-parent mode (see StartShardSearch.collapse_parents).
    pub(super) collapse: bool,
    /// The request's filters, compiled once and shipped verbatim to
    /// every shard (and to a hedge leg, which must run the identical
    /// query or its result would not be interchangeable).
    pub(super) filters: Arc<RequestFilters>,
    /// Per shard, the filter tree that shard receives: the request's
    /// tree with the clauses its placement leaf implies removed. A hedge
    /// leg reads the same entry as its primary.
    pub(super) shard_filters: Arc<Vec<Option<crate::pb::FilterExpr>>>,
    /// Per shard, the proportional `floor_share_ppm`.
    pub(super) shard_floor_shares: Arc<Vec<Option<u32>>>,
    /// Merges every shard's published floor into the running global max.
    pub(super) tracker: Arc<Mutex<FloorTracker>>,
    /// Conflating broadcast cell for the global floor: pumps write raises
    /// here; per-stream forwarders relay whatever is LATEST when they
    /// wake, so a burst of raises becomes one message per stream.
    pub(super) gfloor: Arc<watch::Sender<f32>>,
    /// Per shard, the bits of the highest value a floor of its raised the
    /// global one to, negative infinity when none did. The others pruned
    /// rows under it that only that shard's rows outranked.
    pub(super) raised_to: Arc<Vec<AtomicU32>>,
    /// Per shard, the copies whose floors did that raising.
    pub(super) raised_by: Arc<Vec<RaisedBy>>,
    /// Hedge legs launched (a shard's primary outran its hedge delay) and
    /// hedge legs that beat their primary. Both are pure accounting: a
    /// benchmark cannot otherwise tell "no hedge fired" from "the hedge
    /// fired and did not help".
    pub(super) hedges: Arc<AtomicU64>,
    pub(super) hedge_wins: Arc<AtomicU64>,
    /// The clock every wait on a shard runs on, and whether the request
    /// goes on without a shard that fails.
    pub(super) terms: super::request_entry::FanoutTerms,
}

pub(super) fn floor_message(floor: f32) -> SearchShardRequest {
    SearchShardRequest {
        payload: Some(search_shard_request::Payload::FloorUpdate(FloorUpdate {
            floor,
        })),
    }
}

fn start_shard_search(shard: u32, ctx: &ShardQueryCtx) -> Result<SearchShardRequest, Status> {
    Ok(SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(StartShardSearch {
            read_context: ctx
                .admission
                .as_ref()
                .map(|barrier| barrier.context(shard as usize))
                .transpose()?,
            request_id: ctx.request_id.to_string(),
            k: ctx.k,
            vector: ctx.vector.as_ref().clone(),
            tie_complete: ctx.tie_complete,
            collapse_parents: ctx.collapse,
            geo_filters: ctx.filters.geo.clone(),
            filter: ctx.shard_filters.get(shard as usize).cloned().flatten(),
            enumerate_max_rows: ctx.filters.enumerate_max_rows,
            filter_strategy: ctx.filters.filter_strategy,
            enumerate_all: ctx.filters.enumerate_all,
            staged_selection: ctx.filters.staged_selection,
            patience_saturation_ppm: ctx.filters.patience_saturation_ppm,
            patience_hops: ctx.filters.patience_hops,
            floor_prune: ctx.filters.floor_prune,
            floor_k: ctx.filters.floor_k.or(Some(ctx.k)),
            floor_share_ppm: ctx
                .shard_floor_shares
                .get(shard as usize)
                .copied()
                .flatten(),
            floor_greediness_ppm: ctx.filters.floor_greediness_ppm,
            floor_clamp_min: ctx.filters.floor_clamp_min,
            include_rerank_candidate: ctx.filters.include_rerank_candidate,
            allow_partial_results: ctx.terms.allows_partial(),
            exact_fp32_scan: ctx.filters.exact_fp32_scan,
        })),
    })
}

/// Merge one shard's published floor into the global one.
fn observe_shard_floor(shard: u32, leg: Leg, ctx: &ShardQueryCtx, floor: f32) {
    let mut tracker = ctx.tracker.lock().expect("floor tracker mutex poisoned");
    let raised = tracker.observe(floor);
    if let Some(floor) = raised {
        // Under the tracker's lock, so a shard's two legs record their
        // raises in the order they happened.
        ctx.raised_to[shard as usize].store(floor.to_bits(), AtomicOrdering::Release);
        ctx.raised_by[shard as usize].note(leg);
    }
    drop(tracker);
    if let Some(floor) = raised {
        // send_if_modified with a strict raise: two racing
        // pumps can never lower the broadcast value.
        ctx.gfloor.send_if_modified(|cur| {
            if floor > *cur {
                *cur = floor;
                true
            } else {
                false
            }
        });
    }
}

fn shard_timed_out(shard: u32) -> Status {
    Status::deadline_exceeded(format!("shard {shard} exceeded the shard timeout"))
}

/// One `SearchShard` stream attempt against one node: Start, pump floors
/// both ways, return the terminal Done. An admitted read waits twice, each
/// time within the shard timeout: for this shard's receipt, and once every
/// shard's receipt is in, for its answer. A shard held at the barrier by a
/// slower one is thereby not charged for that shard's delay.
pub(super) async fn run_shard_stream(
    (shard, leg): (u32, Leg),
    mut client: crate::link::NodeLink,
    ctx: ShardQueryCtx,
) -> Result<SearchShardDone, Status> {
    let (req_tx, req_rx) = mpsc::channel::<SearchShardRequest>(8);
    req_tx
        .send(start_shard_search(shard, &ctx)?)
        .await
        .map_err(|_| Status::internal("node request channel closed before Start"))?;
    let Some(admission) = ctx.admission.clone() else {
        let responses = client
            .search_shard(ReceiverStream::new(req_rx))
            .await?
            .into_inner();
        return pump_shard_stream((shard, leg), responses, req_tx, &ctx).await;
    };
    let receipt = async {
        let mut responses = client
            .search_shard(ReceiverStream::new(req_rx))
            .await?
            .into_inner();
        admission.receipt(shard as usize, &mut responses).await?;
        Ok::<_, Status>(responses)
    };
    let responses = tokio::time::timeout_at(ctx.terms.deadline(), receipt)
        .await
        .unwrap_or_else(|_| {
            Err(Status::deadline_exceeded(format!(
                "shard {shard} sent no read receipt within the shard timeout"
            )))
        })?;
    admission.wait().await?;
    let answer = pump_shard_stream((shard, leg), responses, req_tx, &ctx);
    tokio::time::timeout_at(ctx.terms.deadline(), answer)
        .await
        .unwrap_or_else(|_| Err(shard_timed_out(shard)))
}

/// Relay floors both ways until the shard's terminal Done.
async fn pump_shard_stream(
    (shard, leg): (u32, Leg),
    mut responses: crate::link::LinkStream<SearchShardResponse>,
    req_tx: mpsc::Sender<SearchShardRequest>,
    ctx: &ShardQueryCtx,
) -> Result<SearchShardDone, Status> {
    // A late starter (a hedged replica) joins with the floor already
    // raised: seed it immediately instead of waiting for the next raise.
    let current = *ctx.gfloor.borrow();
    if current != f32::NEG_INFINITY {
        let _ = req_tx.try_send(floor_message(current));
    }

    // Conflating forwarder: on every wake, relay only the LATEST floor.
    // try_send on a full channel just drops this raise: floors are
    // monotone, so the next raise supersedes it; a dropped floor delays
    // pruning but never affects results.
    let mut floor_rx = ctx.gfloor.subscribe();
    let forwarder = tokio::spawn(async move {
        while floor_rx.changed().await.is_ok() {
            let floor = *floor_rx.borrow_and_update();
            if let Err(mpsc::error::TrySendError::Closed(_)) = req_tx.try_send(floor_message(floor))
            {
                break;
            }
        }
    });

    let result = loop {
        match crate::vector_read::next(&mut responses).await {
            Ok(Some(SearchShardResponse {
                payload: Some(search_shard_response::Payload::FloorUpdate(u)),
            })) => {
                observe_shard_floor(shard, leg, ctx, u.floor);
            }
            Ok(Some(SearchShardResponse {
                payload: Some(search_shard_response::Payload::Done(done)),
            })) => break Ok(done),
            Ok(Some(_)) => {}
            Ok(None) => {
                break Err(Status::data_loss(format!(
                    "shard {shard}: stream closed before Done"
                )))
            }
            Err(e) => break Err(e),
        }
    };
    forwarder.abort();
    result
}

impl CoordinatorServiceImpl {
    /// The UDP signal socket, bound once (nonblocking: a full local
    /// buffer drops the datagram, which a monotone hint tolerates).
    pub(super) fn floor_socket(&self) -> Option<&Arc<std::net::UdpSocket>> {
        if !self.allow_network {
            return None;
        }
        self.floor_socket
            .get_or_init(|| {
                std::net::UdpSocket::bind(("0.0.0.0", 0)).ok().map(|s| {
                    let _ = s.set_nonblocking(true);
                    Arc::new(s)
                })
            })
            .as_ref()
    }

    /// The UDP signal target for a node address: the same host:port as
    /// its gRPC listener, in the UDP namespace. Resolved once and
    /// cached; IPv4 preferred (the fleet pins IPv4).
    pub(super) fn floor_target(&self, addr: &str) -> Option<std::net::SocketAddr> {
        if !self.allow_network {
            return None;
        }
        let mut cache = self
            .floor_targets
            .lock()
            .expect("floor target cache poisoned");
        if let Some(target) = cache.get(addr) {
            return *target;
        }
        let stripped = addr
            .strip_prefix("http://")
            .or_else(|| addr.strip_prefix("https://"))
            .unwrap_or(addr);
        let resolved = std::net::ToSocketAddrs::to_socket_addrs(stripped)
            .ok()
            .and_then(|addrs| {
                let all: Vec<std::net::SocketAddr> = addrs.collect();
                all.iter()
                    .find(|a| a.is_ipv4())
                    .copied()
                    .or(all.first().copied())
            });
        cache.insert(addr.to_string(), resolved);
        resolved
    }

    /// Fan out a `SearchShard` vector search across configured shards, relaying
    /// monotone global floor raises through a conflating `watch` channel and
    /// applying [`FanoutLimits`] replica hedging and deadlines per shard. A
    /// pass whose top `k` cannot stand without a shard the request goes on
    /// without runs again over the shards that are left.
    pub async fn fanout_search(
        &self,
        request_id: &str,
        vector: &[f32],
        k: u32,
        tie_complete: bool,
        filters: &RequestFilters,
    ) -> Result<FanoutResult, Status> {
        self.check_vector_scan(filters, false)?;
        if self.scoped_vector_scan() && self.query_read_versions.is_none() {
            let (pinned, reads) = self.pin_read_versions().await?;
            let result =
                Box::pin(pinned.fanout_search(request_id, vector, k, tie_complete, filters)).await;
            pinned.validate_read_versions(&reads).await?;
            return result;
        }
        loop {
            let pass = self.fanout_search_pass(request_id, vector, k, tie_complete, filters);
            if let Some(result) = pass.await? {
                return Ok(result);
            }
        }
    }

    /// One pass of [`Self::fanout_search`]; `None` when it must run again.
    async fn fanout_search_pass(
        &self,
        request_id: &str,
        vector: &[f32],
        k: u32,
        tie_complete: bool,
        filters: &RequestFilters,
    ) -> Result<Option<FanoutResult>, Status> {
        let mut scan = self
            .dispatch_vector_shards(request_id, vector, k, tie_complete, false, filters)
            .await?;
        let Some(replies) = scan.replies(self, Some(k as usize)).await? else {
            return Ok(None);
        };
        let mut identities = HashMap::new();
        let mut rerank_candidates: HashMap<u64, crate::pb::RerankCandidatePayload> = HashMap::new();
        for (shard, wall_ms, done) in replies {
            for hit in &done.hits {
                if let Some(identity) = hit.identity.as_ref() {
                    identities.insert((shard, hit.vector_id), identity.clone());
                }
                if let Some(cand) = hit.rerank_candidate.as_ref() {
                    rerank_candidates
                        .entry(hit.vector_id)
                        .or_insert_with(|| cand.clone());
                }
            }
            scan.shard_hits.push((
                shard,
                done.hits
                    .into_iter()
                    .map(|h| (h.vector_id, h.score))
                    .collect(),
            ));
            scan.shard_stats.push(done.stats);
            scan.shard_wall_ms.push((shard, wall_ms));
        }

        scan.known.refuse_unknown(filters)?;

        let hits = merge_topk(scan.shard_hits.iter().cloned(), k as usize)
            .into_iter()
            .map(|h| ScoredHit {
                identity: identities.get(&(h.shard, h.vector_id)).cloned(),
                vector_id: h.vector_id,
                score: h.score,
                parent_id: 0,
                rerank_candidate: rerank_candidates.get(&h.vector_id).cloned(),
            })
            .collect();
        Ok(Some(FanoutResult {
            hits,
            shard_stats: scan.shard_stats,
            shard_hits: scan.shard_hits,
            shard_wall_ms: scan.shard_wall_ms,
            hedges_fired: scan.hedges.load(AtomicOrdering::Relaxed),
            hedge_wins: scan.hedge_wins.load(AtomicOrdering::Relaxed),
            rerank_candidates,
            shards_skipped: scan.skipped,
            parents_colocated: false,
        }))
    }
}
