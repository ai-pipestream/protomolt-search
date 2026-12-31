//! Vector shard dispatch, hedging, and top-k merging.

mod dispatch;
mod hedge;
mod seeded;

use std::sync::atomic::AtomicU32;

use super::*;
pub(super) use dispatch::{CopiesAsked, ShardDispatch, ShardDone, VectorAsk};
pub(super) use seeded::{seed_depth, Seed, PASSES_UNDER_A_CAP};

/// Which of a shard's two copies an attempt asks.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Leg {
    Primary = 0,
    Replica = 1,
}

impl Leg {
    fn other(self) -> Self {
        match self {
            Self::Primary => Self::Replica,
            Self::Replica => Self::Primary,
        }
    }
}

/// Per copy of one shard, the bits of the highest value a floor of that
/// copy raised the global floor to in a pass, negative infinity when it
/// raised nothing. The other shards pruned rows under it that only this
/// shard's rows outranked.
pub(super) struct Raised([AtomicU32; 2]);

impl Default for Raised {
    fn default() -> Self {
        let nothing = || AtomicU32::new(f32::NEG_INFINITY.to_bits());
        Self([nothing(), nothing()])
    }
}

impl Raised {
    fn note(&self, leg: Leg, floor: f32) {
        self.0[leg as usize].store(floor.to_bits(), AtomicOrdering::Release);
    }

    fn by(&self, leg: Leg) -> f32 {
        f32::from_bits(self.0[leg as usize].load(AtomicOrdering::Acquire))
    }

    fn by_either(&self) -> f32 {
        self.by(Leg::Primary).max(self.by(Leg::Replica))
    }
}

/// Everything one shard-stream attempt needs, cheap to clone per attempt
/// (a hedged retry is just a second attempt with the same context).
#[derive(Clone)]
pub(super) struct ShardQueryCtx {
    pub(super) vector_field: Arc<str>,
    pub(super) embedding_model: Arc<str>,
    pub(super) admission: Option<Arc<crate::vector_read::VectorReadBarrier>>,
    /// Per shard, the version of its rows an admitted request reads.
    pub(super) as_of: Arc<Vec<Option<crate::pb::RowsAsOf>>>,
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
    /// Whether the shards' floors are merged and relayed to the other
    /// shards. Off for a seed pass, whose answers must not depend on
    /// which shard published first.
    pub(super) share_floors: bool,
    /// Per shard, the filter tree that shard receives: the request's
    /// tree with the clauses its placement leaf implies removed. A hedge
    /// leg reads the same entry as its primary.
    pub(super) shard_filters: Arc<Vec<Option<crate::pb::FilterExpr>>>,
    /// Per shard, the nodes below it the request already goes on without.
    pub(super) left_out: Arc<Vec<Vec<String>>>,
    /// Whether a relay asks its children whatever the filter rules out.
    pub(super) every_child: bool,
    /// Per shard, the proportional `floor_share_ppm`.
    pub(super) shard_floor_shares: Arc<Vec<Option<u32>>>,
    /// Merges every shard's published floor into the running global max.
    pub(super) tracker: Arc<Mutex<FloorTracker>>,
    /// Conflating broadcast cell for the global floor: pumps write raises
    /// here; per-stream forwarders relay whatever is LATEST when they
    /// wake, so a burst of raises becomes one message per stream.
    pub(super) gfloor: Arc<watch::Sender<f32>>,
    /// Per shard, how high each of its copies raised the global floor.
    pub(super) raised: Arc<Vec<Raised>>,
    /// Hedge legs launched (a shard's primary outran its hedge delay) and
    /// hedge legs that beat their primary. Both are pure accounting: a
    /// benchmark cannot otherwise tell "no hedge fired" from "the hedge
    /// fired and did not help".
    pub(super) hedges: Arc<AtomicU64>,
    pub(super) hedge_wins: Arc<AtomicU64>,
    /// The clock every wait on a shard runs on, and whether the request
    /// goes on without a shard that fails.
    pub(super) terms: super::request_entry::FanoutTerms,
    /// Where the copy of the shard that is asked first is served.
    pub(super) asked: Arc<str>,
    /// When the clock that the two copies of the shard have together runs out.
    pub(super) until: Option<tokio::time::Instant>,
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
            left_out: ctx
                .left_out
                .get(shard as usize)
                .cloned()
                .unwrap_or_default(),
            vector_field: ctx.vector_field.to_string(),
            embedding_model: ctx.embedding_model.to_string(),
            read_context: ctx
                .admission
                .as_ref()
                .map(|barrier| barrier.context(shard as usize))
                .transpose()?,
            as_of: ctx.as_of.get(shard as usize).cloned().flatten(),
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
            prune_floor: ctx.filters.prune_floor,
            rows_since: ctx.filters.rows_since_of(shard as usize),
            max_opportunistic_hops: ctx.filters.max_opportunistic_hops,
            include_rerank_candidate: ctx.filters.include_rerank_candidate,
            allow_partial_results: ctx.terms.allows_partial(),
            caller_timeout_ms: Some(match ctx.until {
                Some(until) => super::request_entry::ms_until(until),
                None => ctx.terms.wait_ms(),
            }),
            exact_fp32_scan: ctx.filters.exact_fp32_scan,
            shard_beam: shard_beam(shard, ctx),
            ask_every_child: ctx.every_child,
        })),
    })
}

/// The beam `SearchRequest.shard_beam_multiple` gives `shard`: the multiple
/// times `k` times the shard's share of the rows, at least 1; `None` when
/// the request names no multiple or the shard has no share.
fn shard_beam(shard: u32, ctx: &ShardQueryCtx) -> Option<u32> {
    let multiple = f64::from(ctx.filters.shard_beam_multiple?);
    let share_ppm = ctx
        .shard_floor_shares
        .get(shard as usize)
        .copied()
        .flatten()?;
    let beam = (multiple * f64::from(ctx.k) * f64::from(share_ppm) / 1_000_000.0).ceil();
    Some((beam as u32).max(1))
}

/// [`shard_beam`] for each of `shards`.
fn shard_beams(ctx: &ShardQueryCtx, shards: usize) -> Vec<Option<u32>> {
    (0..shards as u32)
        .map(|shard| shard_beam(shard, ctx))
        .collect()
}

/// Merge one shard's published floor into the global one.
fn observe_shard_floor(shard: u32, leg: Leg, ctx: &ShardQueryCtx, floor: f32) {
    let mut tracker = ctx.tracker.lock().expect("floor tracker mutex poisoned");
    let raised = tracker.observe(floor);
    if let Some(floor) = raised {
        // Under the tracker's lock, so the raises are recorded in the order
        // they happened and the last one a copy records is its highest.
        ctx.raised[shard as usize].note(leg, floor);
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

/// A shard did not say in time which version of its rows it reads.
fn no_receipt(shard: usize) -> Status {
    Status::deadline_exceeded(format!(
        "shard {shard} sent no read receipt within the shard timeout"
    ))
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
    let (asked, terms) = ((shard as usize, &*ctx.asked), &ctx.terms);
    let late = move || no_receipt(shard as usize);
    let responses = terms.awaited(asked, terms.deadline(), receipt, late);
    let responses = responses.await?;
    admission.wait().await?;
    let answer = pump_shard_stream((shard, leg), responses, req_tx, &ctx);
    let late = move || shard_timed_out(shard);
    terms.awaited(asked, terms.deadline(), answer, late).await
}

/// Relay floors both ways until the shard's terminal Done.
async fn pump_shard_stream(
    (shard, leg): (u32, Leg),
    mut responses: crate::link::LinkStream<SearchShardResponse>,
    req_tx: mpsc::Sender<SearchShardRequest>,
    ctx: &ShardQueryCtx,
) -> Result<SearchShardDone, Status> {
    if !ctx.share_floors {
        return own_answer(shard, &mut responses).await;
    }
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

/// The shard's terminal Done, with its published floors ignored and none
/// relayed to it.
async fn own_answer(
    shard: u32,
    responses: &mut crate::link::LinkStream<SearchShardResponse>,
) -> Result<SearchShardDone, Status> {
    loop {
        match crate::vector_read::next(responses).await? {
            Some(SearchShardResponse {
                payload: Some(search_shard_response::Payload::Done(done)),
            }) => return Ok(done),
            Some(_) => {}
            None => {
                return Err(Status::data_loss(format!(
                    "shard {shard}: stream closed before Done"
                )))
            }
        }
    }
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
    /// pass whose top `k` cannot stand runs again over the shards that are
    /// left.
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
            let (pinned, _) = self.pin_read_versions().await?;
            return Box::pin(pinned.fanout_search(request_id, vector, k, tie_complete, filters))
                .await;
        }
        let ask = VectorAsk {
            request_id,
            vector,
            k,
            tie_complete,
            collapse: false,
            filters,
            stage: crate::pb::QueryStage::Dense,
            copies: CopiesAsked::Both,
        };
        if filters.measures_cap() {
            return self.seeded_cap_search(&ask).await;
        }
        let (scan, replies) = self.standing_vector_pass(&ask).await?;
        best_rows(scan, replies, k, filters)
    }
}

/// The best `k` rows of the pass that stood.
pub(super) fn best_rows(
    mut scan: ShardDispatch,
    replies: Vec<ShardDone>,
    k: u32,
    filters: &RequestFilters,
) -> Result<FanoutResult, Status> {
    let mut identities = HashMap::new();
    let mut rerank_candidates: HashMap<u64, crate::pb::RerankCandidatePayload> = HashMap::new();
    let mut opportunistic = Vec::new();
    for (shard, wall_ms, mut done) in replies {
        if filters.max_opportunistic_hops.is_none() && !done.opportunistic_hits.is_empty() {
            return Err(opportunistic::unasked(shard));
        }
        opportunistic.append(&mut done.opportunistic_hits);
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

    let hits: Vec<ScoredHit> = merge_topk(scan.shard_hits.iter().cloned(), k as usize)
        .into_iter()
        .map(|h| ScoredHit {
            identity: identities.get(&(h.shard, h.vector_id)).cloned(),
            vector_id: h.vector_id,
            score: h.score,
            parent_id: 0,
            rerank_candidate: rerank_candidates.get(&h.vector_id).cloned(),
            ..Default::default()
        })
        .collect();
    Ok(FanoutResult {
        opportunistic: opportunistic::beside(&hits, k, opportunistic),
        hits,
        shard_stats: scan.shard_stats,
        shard_hits: scan.shard_hits,
        shard_wall_ms: scan.shard_wall_ms,
        hedges_fired: scan.hedges.load(AtomicOrdering::Relaxed),
        hedge_wins: scan.hedge_wins.load(AtomicOrdering::Relaxed),
        passes_dropped: scan.dropped.passes,
        passes_dropped_other_copy: scan.dropped.other_copy,
        rerank_candidates,
        shards_skipped: scan.skipped,
        parents_colocated: false,
        seeded_cap: None,
        seeded_cap_dropped: false,
        seeded_cap_lowered: false,
    })
}
