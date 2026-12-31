//! Per-shard dispatch of the hybrid legs and local fusion requests.

use super::super::hybrid_context::{local_fusion_request, HybridRound, ShardVectorRead};
use super::super::lexical_round::ignored_left_out;
use super::raw_legs::VectorLeg;
use super::*;
use crate::pb::QueryStage;

pub(super) enum LocalHybridReply {
    Clustered {
        response: crate::pb::ShardLegsResponse,
        vector: Vec<(u64, f64)>,
    },
    Plain(crate::pb::HybridShardResponse),
}

/// A shard's index and the one call that serves both of its legs, with how
/// long the shard was given.
pub(super) type HybridTask<T> = (
    usize,
    tokio::task::JoinHandle<(Duration, Result<T, Status>)>,
);

impl CoordinatorServiceImpl {
    /// One shard's reply and how long it took, or None for a shard the
    /// request goes on without. One call serves both legs of a shard, so a
    /// shard that fails is missing from both. `rows` counts the rows of a
    /// reply.
    pub(super) async fn hybrid_reply<T>(
        &self,
        (shard, task): HybridTask<T>,
        admission: &Option<Arc<crate::vector_read::VectorReadBarrier>>,
        rows: impl Fn(&T) -> usize,
    ) -> Result<Option<(u32, Duration, T)>, Status> {
        let (elapsed, reply) = task
            .await
            .map_err(|error| Status::internal(format!("hybrid shard task failed: {error}")))?;
        match reply {
            Ok(reply) => {
                self.shard_answered(ShardReport {
                    shard,
                    stage: QueryStage::Hybrid,
                    by_replica: false,
                    rows: rows(&reply) as u64,
                    elapsed,
                });
                Ok(Some((shard as u32, elapsed, reply)))
            }
            Err(error) if self.lose_shard(shard, QueryStage::Hybrid, &error, elapsed) => {
                if let Some(admission) = admission {
                    admission.excuse(shard);
                }
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Close a hybrid round: its read barrier must have settled, and a
    /// round none of whose shards answered fails the request.
    pub(super) async fn hybrid_round_closed(
        &self,
        admission: &Option<Arc<crate::vector_read::VectorReadBarrier>>,
        answered: usize,
    ) -> Result<(), Status> {
        if let Some(admission) = admission {
            admission.wait().await?;
        }
        if answered == 0 {
            self.require_an_answer()?;
        }
        Ok(())
    }

    pub(super) fn spawn_global_hybrid(
        &self,
        round: HybridRound<'_>,
        mask: Option<&crate::placement::ShardMask>,
        admission: &Option<Arc<crate::vector_read::VectorReadBarrier>>,
        vector_leg: VectorLeg,
    ) -> Result<Vec<HybridTask<crate::pb::ShardLegsResponse>>, Status> {
        let query = round.query();
        let clustered = vector_leg == VectorLeg::Clustered;
        let lexical_only = vector_leg != VectorLeg::WithLexical;
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        let deadline = self.fanout_deadline();
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if mask.is_some_and(|mask| mask.skipped[shard]) || self.shard_lost(shard) {
                continue;
            }
            let mut request = round.shard_request(
                self.bm25_params,
                shard,
                ShardVectorRead {
                    field: self.vector_field()?,
                    model: self.embedding_model()?,
                    context: admission
                        .as_ref()
                        .map(|barrier| barrier.context(shard))
                        .transpose()?,
                },
                Self::shard_filter_tree(query.input().filters(), mask, shard),
                lexical_only,
                false,
            );
            // The rows of a clustered provider are of every shard, those below a
            // relay among them, so there the relay answers for all or is lost.
            if !clustered {
                request.left_out = self.scan_left_out(shard);
                request.allow_partial_results = self.may_list_partly(shard);
            }
            let names_any = !request.left_out.is_empty();
            request.caller_timeout_ms = Some(self.fanout_timeout_ms());
            request.ask_every_child = self.asks_every_shard;
            let mut client = self.node_client(node)?;
            let asked = self.shard_call(shard, deadline);
            let task = tokio::spawn(async move {
                let started = std::time::Instant::now();
                let call = client.shard_legs(request);
                let reply = asked.answer("hybrid shard legs", call).await;
                let heeded = reply.and_then(|legs| match names_any && !legs.left_out_heeded {
                    true => Err(ignored_left_out(shard as u32)),
                    false => Ok(legs),
                });
                (started.elapsed(), heeded)
            });
            tasks.push((shard, task));
        }
        Ok(tasks)
    }

    pub(super) fn spawn_local_hybrid(
        &self,
        round: HybridRound<'_>,
        mask: Option<&crate::placement::ShardMask>,
        admission: &Option<Arc<crate::vector_read::VectorReadBarrier>>,
        clustered: bool,
        vector_legs: &[Vec<(u64, f64)>],
    ) -> Result<Vec<HybridTask<LocalHybridReply>>, Status> {
        let query = round.query();
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        let deadline = self.fanout_deadline();
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if mask.is_some_and(|mask| mask.skipped[shard]) || self.shard_lost(shard) {
                continue;
            }
            let mut request = round.shard_request(
                self.bm25_params,
                shard,
                ShardVectorRead {
                    field: self.vector_field()?,
                    model: self.embedding_model()?,
                    context: admission
                        .as_ref()
                        .map(|barrier| barrier.context(shard))
                        .transpose()?,
                },
                Self::shard_filter_tree(query.input().filters(), mask, shard),
                clustered,
                true,
            );
            request.caller_timeout_ms = Some(self.fanout_timeout_ms());
            request.ask_every_child = self.asks_every_shard;
            let mut client = self.node_client(node)?;
            let local_vectors = clustered.then(|| vector_legs[shard].clone());
            let legs = query.legs();
            let asked = self.shard_call(shard, deadline);
            let task = tokio::spawn(async move {
                let started = std::time::Instant::now();
                let reply = match local_vectors {
                    Some(vector) => {
                        let call = client.shard_legs(request);
                        asked
                            .answer("hybrid shard legs", call)
                            .await
                            .map(|response| LocalHybridReply::Clustered { response, vector })
                    }
                    None => {
                        let call = client.hybrid_shard(local_fusion_request(request, legs));
                        asked
                            .answer("hybrid shard fusion", call)
                            .await
                            .map(LocalHybridReply::Plain)
                    }
                };
                (started.elapsed(), reply)
            });
            tasks.push((shard, task));
        }
        Ok(tasks)
    }
}
