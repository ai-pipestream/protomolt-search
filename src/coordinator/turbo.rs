//! Embedding backend checks and bounded SPLADE fan-out.

use std::collections::BTreeMap;

use super::*;

/// SPLADE inputs after top-k range and deadline admission.
struct SpladeFanout<'a> {
    field: &'a str,
    query_weights: &'a [(String, f32)],
    query_l1_slack: f32,
    k: usize,
    wire_k: u32,
    filter_cel: &'a str,
    finish_deadline_us: u64,
}

type SpladeReply = (usize, Result<crate::pb::ScoreSpladeResponse, Status>);

impl CoordinatorServiceImpl {
    /// Verify a remote `turbo-kserve` endpoint against an expected index-generation handshake.
    #[cfg(feature = "net")]
    pub async fn verify_remote_turbo_handshake(
        &self,
        endpoint: &str,
        expected: turbo_client::IndexGenerationHandshake,
    ) -> Result<(), Status> {
        let opts = crate::analyzer::RemoteCallOptions {
            tls: self.client_tls.clone(),
            expected_handshake: Some(expected.clone()),
            ..Default::default()
        };
        let _ =
            crate::analyzer::connect_verified_turbo_client(endpoint, None, &opts, expected).await?;
        Ok(())
    }

    /// Rescore a Stage-1 `(doc_id, score)` shortlist against a higher-dimensional
    /// Matryoshka tier, returning it re-sorted by the tier score. Every
    /// candidate is scored in the tier's space or the call refuses by name:
    /// a Stage-1 score is never ranked among tier scores.
    pub fn rescore_matryoshka_shortlist(
        &self,
        candidates: &[(u64, f32)],
        query: &[f32],
        target_dim: u32,
    ) -> Result<Vec<(u64, f32)>, Status> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let coordinator = self.request_snapshot().unwrap_or_else(|| self.clone());
        let candidate_ids: Vec<u64> = candidates.iter().map(|&(id, _)| id).collect();
        // Every shard is resolved before any is scored, so a layout with a
        // remote shard refuses without scoring the shards before it.
        let mut nodes = Vec::with_capacity(coordinator.node_addrs.len());
        for addr in &coordinator.node_addrs {
            match coordinator.node_client(addr)? {
                crate::link::NodeLink::Local(node) => nodes.push(node),
                #[cfg(feature = "net")]
                crate::link::NodeLink::Remote(_) => {
                    return Err(Status::failed_precondition(format!(
                        "Matryoshka rescoring reads retained tiers from in-process shards \
                         only, and shard {} at {addr} is remote",
                        nodes.len()
                    )));
                }
            }
        }
        let mut tier_scores: HashMap<u64, f32> = HashMap::with_capacity(candidates.len());
        for node in nodes {
            tier_scores.extend(node.rescore_matryoshka_tier(target_dim, query, &candidate_ids)?);
        }
        let mut rescored = Vec::with_capacity(candidates.len());
        for &(id, _) in candidates {
            let Some(&score) = tier_scores.get(&id) else {
                return Err(Status::failed_precondition(format!(
                    "Matryoshka rescore candidate {id} has no live tier-{target_dim} row on any shard"
                )));
            };
            rescored.push((id, score));
        }
        rescored.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(rescored)
    }

    /// Score quantized SPLADE 128-doc Block-Max postings on every unmasked
    /// shard at once, with CEL filter admission, each shard held to one
    /// pinned read version.
    pub async fn score_splade(
        &self,
        field: &str,
        query_weights: &[(String, f32)],
        query_l1_slack: f32,
        k: usize,
        filter_cel: &str,
    ) -> Result<Vec<(u64, f32)>, Status> {
        self.score_splade_with_deadline(field, query_weights, query_l1_slack, k, filter_cel, 0)
            .await
    }

    /// Fan out quantized SPLADE scoring bounded by an absolute microsecond deadline (`0` = unbounded).
    pub async fn score_splade_with_deadline(
        &self,
        field: &str,
        query_weights: &[(String, f32)],
        query_l1_slack: f32,
        k: usize,
        filter_cel: &str,
        finish_deadline_us: u64,
    ) -> Result<Vec<(u64, f32)>, Status> {
        // A caller that holds pinned read versions also holds the shard
        // list they were read from; only an unpinned call takes the map's.
        let coordinator = match self.query_read_versions {
            Some(_) => self.clone(),
            None => self.request_snapshot().unwrap_or_else(|| self.clone()),
        };
        let max_k = coordinator.knobs.max_k();
        if k > max_k as usize {
            return Err(Status::invalid_argument(format!(
                "k={k} exceeds this coordinator's max_k={max_k}; lower k or raise --max-k"
            )));
        }
        let wire_k = u32::try_from(k)
            .map_err(|_| Status::invalid_argument("SPLADE k exceeds the wire range"))?;
        let remaining = crate::turbo_bridge::remaining_deadline_duration(finish_deadline_us)?;
        if k == 0 || query_weights.is_empty() {
            return Ok(Vec::new());
        }
        let run = coordinator.score_splade_pinned(SpladeFanout {
            field,
            query_weights,
            query_l1_slack,
            k,
            wire_k,
            filter_cel,
            finish_deadline_us,
        });
        let result = match remaining {
            Some(remaining) => tokio::time::timeout(remaining, run)
                .await
                .map_err(|_| Status::deadline_exceeded("SPLADE query deadline expired"))?,
            None => run.await,
        };
        if matches!(&result, Err(status) if status.code() == tonic::Code::Cancelled)
            && crate::turbo_bridge::remaining_deadline_duration(finish_deadline_us).is_err()
        {
            return Err(Status::deadline_exceeded("SPLADE query deadline expired"));
        }
        result
    }

    /// Score under one read version per shard. A caller that already
    /// holds a pinned set scores under it; otherwise the versions are
    /// read here and read again after the fan-out, and a shard that
    /// moved in between refuses the answer.
    async fn score_splade_pinned(
        &self,
        query: SpladeFanout<'_>,
    ) -> Result<Vec<(u64, f32)>, Status> {
        let Some(claims) = self.query_read_versions.clone() else {
            let (pinned, reads) = self.pin_read_versions().await?;
            let result = Box::pin(pinned.score_splade_pinned(query)).await;
            pinned.validate_read_versions(&reads).await?;
            return result;
        };
        if claims.len() != self.node_addrs.len() {
            return Err(Status::failed_precondition(
                "SPLADE scoring needs the complete statistics read set",
            ));
        }
        let filters = RequestFilters::compile(&[], query.filter_cel)?;
        let mask = self.shard_mask(filters.tree.as_ref());
        let mut known = Self::filter_known(&filters, mask.as_ref());
        let (tasks, asked) = self.spawn_splade_shards(&query, &filters, mask.as_ref(), &claims)?;
        let mut merged: Vec<(u64, f32)> = Vec::new();
        for (shard, reply) in Self::splade_replies(tasks, &asked).await? {
            if StatsClaim::required(reply.stats_epoch, &reply.stats_incarnation)? != claims[shard] {
                return Err(Status::failed_precondition(
                    "query data changed during SPLADE scoring; restart the query",
                ));
            }
            known.merge_shard(shard, &[], &reply.filter_columns_known)?;
            merged.extend(reply.hits.into_iter().map(|hit| (hit.doc_id, hit.score)));
        }
        known.refuse_unknown(&filters)?;
        merged.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        merged.truncate(query.k);
        Ok(merged)
    }

    /// Every asked shard's reply, in shard order. A refusal is returned
    /// once every asked shard below it has replied: it is the lowest
    /// refusing shard's whichever shard answered first, and a shard above
    /// it that never answers cannot hold it back.
    async fn splade_replies(
        mut tasks: tokio::task::JoinSet<SpladeReply>,
        asked: &[usize],
    ) -> Result<BTreeMap<usize, crate::pb::ScoreSpladeResponse>, Status> {
        let mut answers = BTreeMap::new();
        while let Some(joined) = tasks.join_next().await {
            let (shard, answer) = joined
                .map_err(|err| Status::internal(format!("SPLADE shard task failed: {err}")))?;
            answers.insert(shard, answer);
            for shard in asked {
                match answers.get(shard) {
                    Some(Err(refusal)) => return Err(refusal.clone()),
                    Some(Ok(_)) => {}
                    None => break,
                }
            }
        }
        answers
            .into_iter()
            .map(|(shard, answer)| Ok((shard, answer?)))
            .collect()
    }

    /// One ScoreSplade call per unmasked shard, all in flight together and
    /// each naming the read version its shard is pinned to, with the
    /// shards asked in ascending order. Dropping the returned set aborts
    /// the calls that have not answered.
    fn spawn_splade_shards(
        &self,
        query: &SpladeFanout<'_>,
        filters: &RequestFilters,
        mask: Option<&crate::placement::ShardMask>,
        claims: &[StatsClaim],
    ) -> Result<(tokio::task::JoinSet<SpladeReply>, Vec<usize>), Status> {
        let wire_weights: Vec<crate::pb::SpladeTermWeight> = query
            .query_weights
            .iter()
            .map(|(term, weight)| crate::pb::SpladeTermWeight {
                term: term.clone(),
                weight: *weight,
            })
            .collect();
        let mut tasks = tokio::task::JoinSet::new();
        let mut asked = Vec::with_capacity(self.node_addrs.len());
        for (shard, addr) in self.node_addrs.iter().enumerate() {
            if mask.is_some_and(|m| m.skipped[shard]) {
                continue;
            }
            let claim = claims[shard];
            let mut link = self.node_client(addr)?;
            let mut request = Request::new(crate::pb::ScoreSpladeRequest {
                field: query.field.to_string(),
                query_weights: wire_weights.clone(),
                query_l1_slack: query.query_l1_slack,
                k: query.wire_k,
                filter: Self::shard_filter_tree(filters, mask, shard),
                initial_floor: 0.0,
                visibility: self.document_visibility.clone(),
                expected_stats_epoch: claim.epoch,
                expected_stats_incarnation: claim.incarnation(),
            });
            if let Some(remaining) =
                crate::turbo_bridge::remaining_deadline_duration(query.finish_deadline_us)?
            {
                request.set_timeout(remaining);
            }
            tasks.spawn(async move {
                let reply = link.score_splade(request).await;
                (shard, reply.map(tonic::Response::into_inner))
            });
            asked.push(shard);
        }
        Ok((tasks, asked))
    }
}
