//! Shared flat and fused BM25 fan-out and certified winner reduction.

use super::lexical_stream::ToldBelow;
use super::*;
use crate::bm25_start::Bm25Start;
use crate::pb::QueryIssueReason::ShardTimeout;
use crate::pb::{QueryIssue, QueryStage};

struct PreparedRound<'a> {
    request: Bm25QueryRequest,
    claims: &'a [StatsClaim],
    phrase: Option<(usize, &'a [f32], u64)>,
    timing: Option<FusedTiming>,
}

#[derive(Clone, Copy)]
struct FusedTiming {
    timing: RoundTiming,
    fields: usize,
    terms: usize,
}
pub(super) struct Bm25Reply {
    pub(super) shard: u32,
    pub(super) response: Bm25QueryResponse,
    pub(super) fingerprint: Option<String>,
    pub(super) millis: f64,
}

impl CoordinatorServiceImpl {
    pub(super) async fn bm25_query_round(
        &self,
        round: FlatRound<'_>,
    ) -> Result<AggregatedHits, Status> {
        let FlatRound {
            query,
            terms,
            analysis_fingerprint,
            global,
            claims,
        } = round;
        if self.node_addrs.is_empty() {
            return Err(Status::failed_precondition("no shard nodes configured"));
        }
        let request = Bm25QueryRequest {
            analysis_fingerprint,
            terms: terms.to_vec(),
            global_doc_count: global.doc_count,
            global_total_doc_length: global.total_doc_length,
            global_doc_frequencies: global.dfs.clone(),
            k1: self.bm25_params.k1 as f32,
            b: self.bm25_params.b as f32,
            ..query.options().request()
        };
        self.execute_bm25_round(PreparedRound {
            request,
            claims,
            phrase: None,
            timing: None,
        })
        .await
    }
    fn build_fused_legs(&self, round: &FusedRound<'_>) -> Vec<crate::pb::Bm25FieldLeg> {
        debug_assert_eq!(round.phrase_legs.len(), round.fields.len());
        debug_assert_eq!(round.fingerprints.len(), round.fields.len());
        round
            .fields
            .iter()
            .enumerate()
            .map(|(fi, f)| crate::pb::Bm25FieldLeg {
                field: f.field.clone(),
                terms: round.field_terms[fi].clone(),
                global_total_doc_length: round.globals.totals[fi],
                global_doc_frequencies: round.globals.dfs[fi].clone(),
                weight: f.weight,
                k1: if f.k1 == 0.0 {
                    self.bm25_params.k1 as f32
                } else {
                    f.k1
                },
                b: if f.b == 0.0 {
                    self.bm25_params.b as f32
                } else {
                    f.b
                },
                analysis_fingerprint: round.fingerprints[fi],
                phrase: round.phrase_legs[fi].clone(),
            })
            .collect()
    }

    pub(super) async fn bm25_fused_round(
        &self,
        round: FusedRound<'_>,
    ) -> Result<AggregatedHits, Status> {
        let legs = self.build_fused_legs(&round);
        let FusedRound {
            query,
            fields,
            field_terms,
            globals,
            claims,
            phrase,
            timing,
            ..
        } = round;
        let k = query.k();
        let min_score = query.request().min_score;
        let doc_count = globals.doc_count;
        if timing.trace {
            for l in &legs {
                eprintln!(
                    "bm25-fused leg: field={:?} terms={:?} dfs={:?} total_len={} w={} k1={} b={} \
                     | req k={k} N={doc_count} min_score={min_score}",
                    l.field,
                    l.terms,
                    l.global_doc_frequencies,
                    l.global_total_doc_length,
                    l.weight,
                    l.k1,
                    l.b
                );
            }
        }
        let request = Bm25QueryRequest {
            global_doc_count: doc_count,
            fields: legs,
            ..query.request()
        };
        self.execute_bm25_round(PreparedRound {
            request,
            claims,
            phrase,
            timing: Some(FusedTiming {
                timing,
                fields: fields.len(),
                terms: field_terms.iter().map(Vec::len).sum(),
            }),
        })
        .await
    }
    /// Score one round on every shard the request still asks, under the
    /// statistics the round was prepared with. A shard that fails is left
    /// out when the request goes on without it; the statistics stay as
    /// they were read.
    async fn execute_bm25_round(&self, round: PreparedRound<'_>) -> Result<AggregatedHits, Status> {
        let mask = self.shard_mask(round.request.filter.as_ref());
        let scored = async {
            loop {
                if let Some(hits) = self.bm25_round_pass(&round, mask.as_ref()).await? {
                    return Ok(hits);
                }
            }
        };
        let unasked = self.check_unasked_shards(mask.as_ref(), round.claims);
        Ok(tokio::try_join!(scored, unasked)?.0)
    }

    /// One pass of the scoring round. None when the pass must run again:
    /// the shards of a streamed pass prune against one shared floor, and a
    /// shard that fails raised it with rows the answer cannot keep.
    async fn bm25_round_pass(
        &self,
        round: &PreparedRound<'_>,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<Option<AggregatedHits>, Status> {
        let stream_enabled = self.bm25_stream;
        let relay = stream_enabled
            .then(|| watch::channel(super::lexical_stream::start_floor(&round.request)))
            .map(|(tx, rx)| (Arc::new(tx), rx));
        let stream_heap = stream_enabled.then(|| {
            Arc::new(Mutex::new(Bm25StreamHeap {
                heap: std::collections::BinaryHeap::with_capacity(round.request.k as usize + 1),
                floors_sent: 0,
                progress: self.query_progress.clone(),
            }))
        });
        let mut tasks = self.spawn_bm25_round(round, mask, relay, stream_heap.clone())?;
        let Some(mut replies) = self.bm25_replies(&mut tasks).await? else {
            return Ok(None);
        };
        if replies.is_empty() {
            self.require_an_answer()?;
        }
        replies.sort_by_key(|(_, reply)| reply.shard);
        let mut merged = super::lexical_reduce::RoundMerge::new(&round.request);
        for (elapsed, reply) in replies {
            self.shard_answered(ShardReport {
                shard: reply.shard as usize,
                stage: QueryStage::Lexical,
                by_replica: false,
                rows: reply.response.hits.len() as u64,
                elapsed,
            });
            merged.accept(reply)?;
        }
        merged.validate_columns(mask)?;
        let summaries = merged.summaries()?;
        self.publish_bm25_snapshot(stream_heap.as_ref(), merged.fingerprint());
        let t_query = round.timing.map(|t| t.timing.started.elapsed());
        if round.timing.is_some_and(|t| t.timing.trace) {
            merged.trace_shards();
        }
        let prune = RoundPrune {
            segments: merged.prune(),
            shards_skipped: mask.as_ref().map_or(0, |mask| mask.skipped_count()),
        };
        let hits = finish_bm25_hits(merged.into_hits(), stream_heap, round.request.k)?;
        trace_fused_timing(round.timing, t_query);
        Ok(Some((
            hits,
            summaries.0,
            summaries.1,
            summaries.2,
            summaries.3,
            prune,
        )))
    }

    /// What the shards of one pass answered. None when the pass must run again.
    ///
    /// A shard that was silent, or a node below a relay, used up the time that all of
    /// them have. The others still awaited are heard too then: another pass would wait
    /// for a second silent one all over again.
    async fn bm25_replies(
        &self,
        tasks: &mut tokio::task::JoinSet<RoundTask>,
    ) -> Result<Option<Vec<(Duration, Bm25Reply)>>, Status> {
        let mut replies = Vec::new();
        let mut again = false;
        let late = |error: &Status| error.code() == tonic::Code::DeadlineExceeded;
        while let Some(joined) = tasks.join_next().await {
            let (shard, elapsed, reply) =
                joined.map_err(|e| Status::internal(format!("bm25 query task failed: {e}")))?;
            match reply {
                Ok((told, reply)) => {
                    let news = !self.lost_below(shard, &told.1);
                    let silent = |issue: &QueryIssue| issue.reason() == ShardTimeout;
                    let waited = told.1.iter().any(silent);
                    self.first_read_told(shard, told.0, told.1)?;
                    match reply {
                        Some(reply) => replies.push((elapsed, reply)),
                        None if news && waited => again = true,
                        None if news => return Ok(None),
                        None => return Err(incomplete(shard)),
                    }
                }
                Err(error) if self.lose_shard(shard, QueryStage::Lexical, &error, elapsed) => {
                    again |= self.bm25_stream;
                    if again && !late(&error) {
                        return Ok(None);
                    }
                }
                Err(error) => return Err(error),
            }
        }
        Ok((!again).then_some(replies))
    }

    fn spawn_bm25_round(
        &self,
        round: &PreparedRound<'_>,
        mask: Option<&crate::placement::ShardMask>,
        relay: Option<FloorRelay>,
        heap: Option<Arc<Mutex<Bm25StreamHeap>>>,
    ) -> Result<tokio::task::JoinSet<RoundTask>, Status> {
        let mut tasks = tokio::task::JoinSet::new();
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if mask.is_some_and(|m| m.skipped[shard]) || self.shard_lost(shard) {
                continue;
            }
            let mut request = round.request.clone();
            request.expected_stats_epoch = round.claims[shard].epoch;
            request.expected_stats_incarnation = round.claims[shard].incarnation();
            request.as_of = round.claims[shard].as_of();
            request.left_out = self.scan_left_out(shard);
            request.allow_partial_results = self.may_read_partly(shard);
            request.caller_timeout_ms = Some(self.fanout_timeout_ms());
            let start = match round.phrase {
                Some((leg, weights, _)) => Bm25Start::Phrase(
                    request,
                    Box::new(crate::pb::Bm25PhraseQueryRequest {
                        query: None,
                        phrase_leg: leg as u32,
                        phrase_term_weights: weights.to_vec(),
                    }),
                ),
                None => Bm25Start::Query(request),
            };
            let transport = ShardRound {
                shard: shard as u32,
                start,
                client: self.node_client(node)?,
                relay: relay.clone(),
                heap: heap.clone(),
                asked: self.shard_call(shard, self.fanout_deadline()),
            };
            tasks.spawn(transport.run());
        }
        Ok(tasks)
    }

    fn publish_bm25_snapshot(
        &self,
        heap: Option<&Arc<Mutex<Bm25StreamHeap>>>,
        fingerprint: Option<&String>,
    ) {
        if self.query_progress.is_none() {
            return;
        }
        if let (Some(heap), Some(fingerprint)) = (heap, fingerprint) {
            let snapshot = super::lexical_stream::lexical_snapshot(
                &heap.lock().expect("BM25 stream heap poisoned"),
            );
            super::lexical_stream::publish_lexical_progress(
                self.query_progress.as_deref(),
                snapshot,
                fingerprint.clone(),
            );
        }
    }
}

type FloorRelay = (Arc<watch::Sender<f32>>, watch::Receiver<f32>);
/// What one task of a round returns: its index, how long it was given, and
/// its reply.
type RoundTask = (usize, Duration, Result<ShardReply, Status>);
/// What a shard says of the nodes below it, and its reply. None from a relay that
/// has to be asked again.
type ShardReply = (ToldBelow, Option<Bm25Reply>);

/// One shard's part of a round.
struct ShardRound {
    shard: u32,
    start: Bm25Start,
    client: crate::link::NodeLink,
    relay: Option<FloorRelay>,
    heap: Option<Arc<Mutex<Bm25StreamHeap>>>,
    asked: ShardCall,
}

impl ShardRound {
    async fn run(self) -> RoundTask {
        let (shard, started) = (self.shard, std::time::Instant::now());
        let names_any = !self.start.query().left_out.is_empty();
        let answer = self.answer().await;
        let elapsed = started.elapsed();
        let reply = answer.and_then(|(told, response, fingerprint)| {
            if names_any && response.as_ref().is_some_and(|it| !it.left_out_heeded) {
                return Err(ignored_left_out(shard));
            }
            let reply = response.map(|response| Bm25Reply {
                shard,
                response,
                fingerprint,
                millis: elapsed.as_secs_f64() * 1000.0,
            });
            Ok((told, reply))
        });
        (shard as usize, elapsed, reply)
    }

    /// What the shard says of the nodes below it, its certified response and, from a
    /// streamed round, its scoring fingerprint.
    async fn answer(
        mut self,
    ) -> Result<(ToldBelow, Option<Bm25QueryResponse>, Option<String>), Status> {
        if let Some((tx, rx)) = self.relay {
            let run = stream_bm25_shard(
                self.shard,
                self.start.query().k as usize,
                self.client,
                self.start,
                tx,
                rx,
                self.heap.expect("relay has heap"),
            );
            let result = tokio::time::timeout_at(self.asked.deadline(), run)
                .await
                .map_err(|_| {
                    Status::deadline_exceeded(format!(
                        "BM25 shard {} exceeded the shard timeout",
                        self.shard
                    ))
                })??;
            let fingerprint = Some(result.scoring_fingerprint);
            return Ok((result.told, result.response, fingerprint));
        }
        let mut response = match self.start {
            Bm25Start::Phrase(query, phrase) => {
                let request = crate::pb::Bm25PhraseQueryRequest {
                    query: Some(query),
                    ..*phrase
                };
                let call = self.client.bm25_phrase_query(request);
                self.asked.answer("BM25 phrase query", call).await
            }
            Bm25Start::Query(request) => {
                let call = self.client.bm25_query(request);
                self.asked.answer("BM25 query", call).await
            }
        }?;
        let told = (
            response.coverage.take(),
            std::mem::take(&mut response.issues),
        );
        Ok((told, Some(response), None))
    }
}

fn incomplete(shard: usize) -> Status {
    Status::cancelled(format!("shard {shard}: BM25 scan did not complete"))
}

/// A relay of a version that takes no names for this call answered for nodes that
/// the request goes on without.
pub(super) fn ignored_left_out(shard: u32) -> Status {
    Status::unavailable(format!(
        "shard {shard}: the relay did not say that it leaves out the nodes this request goes \
         on without"
    ))
}

fn trace_fused_timing(timing: Option<FusedTiming>, query_elapsed: Option<Duration>) {
    if let Some(t) = timing.filter(|t| t.timing.trace) {
        let t_query = query_elapsed.expect("fused round has timing");
        let ms = |d: Duration| d.as_secs_f64() * 1000.0;
        eprintln!("bm25-fused: analyze {:.1} ms, term-stats {:.1} ms, query fan-out {:.1} ms, merge {:.1} ms  ({} fields, {} terms)", ms(t.timing.analyzed), ms(t.timing.stats - t.timing.analyzed), ms(t_query - t.timing.stats), ms(t.timing.started.elapsed() - t_query), t.fields, t.terms);
    }
}

/// The best `k` hits of the round, best first. A streamed round certifies
/// them against the rows it kept from the candidate streams.
pub(super) fn finish_bm25_hits(
    mut all: Vec<(u32, Bm25Hit)>,
    stream_heap: Option<Arc<Mutex<Bm25StreamHeap>>>,
    k: u32,
) -> Result<Vec<Bm25Hit>, Status> {
    all.sort_by(|(sa, a), (sb, b)| {
        (b.score + 0.0)
            .total_cmp(&(a.score + 0.0))
            .then_with(|| sa.cmp(sb))
            .then_with(|| a.doc_id.cmp(&b.doc_id))
    });
    if let Some(stream_heap) = stream_heap {
        let mut winners: Vec<MergedHit> = {
            let state = stream_heap.lock().expect("BM25 stream heap poisoned");
            state.heap.iter().map(|entry| entry.0).collect()
        };
        winners.sort_by(crate::merge::cmp_lexical_hits);
        certify_winners(&all, &winners, k as usize)?;
    }
    all.truncate(k as usize);
    Ok(all.into_iter().map(|(_, hit)| hit).collect())
}

/// The `k` best of the certified responses must be the rows the candidate
/// streams left as winners, with the same scores.
fn certify_winners(
    ranked: &[(u32, Bm25Hit)],
    winners: &[MergedHit],
    k: usize,
) -> Result<(), Status> {
    let same = |(shard, hit): &(u32, Bm25Hit), winner: &MergedHit| {
        *shard == winner.shard && hit.doc_id == winner.vector_id
    };
    for (at, winner) in winners.iter().enumerate() {
        let (id, shard) = (winner.vector_id, winner.shard);
        let hit = match ranked.get(at).filter(|row| same(row, winner)) {
            Some((_, hit)) => hit,
            None => match ranked.iter().find(|row| same(row, winner)) {
                Some((_, hit)) if hit.score.to_bits() == winner.score.to_bits() => {
                    return Err(Status::data_loss(format!(
                        "a certified response ranks a hit above BM25 global winner {id} from \
                         shard {shard} that no candidate stream carried"
                    )));
                }
                Some((_, hit)) => hit,
                None => {
                    return Err(Status::data_loss(format!(
                        "BM25 global winner {id} from shard {shard} was absent from its certified \
                         local top-k"
                    )));
                }
            },
        };
        if hit.score.to_bits() != winner.score.to_bits() {
            return Err(Status::data_loss(format!(
                "BM25 global winner {id} from shard {shard} changed score from {:?} in the \
                 candidate stream to {:?} in the certified response",
                winner.score, hit.score
            )));
        }
    }
    let expected = ranked.len().min(k);
    if winners.len() != expected {
        return Err(Status::data_loss(format!(
            "the certified responses hold {expected} BM25 winners but the candidate streams \
             carried {}",
            winners.len()
        )));
    }
    Ok(())
}
