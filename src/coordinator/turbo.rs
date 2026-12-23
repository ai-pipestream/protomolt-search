//! Embedding backend checks and bounded SPLADE and Matryoshka fan-outs.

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

/// One shard's answer, by shard index.
type ShardReply<T> = (usize, Result<T, Status>);

type SpladeReply = ShardReply<crate::pb::ScoreSpladeResponse>;

/// The shards asked, in ascending order, each with the task asking it.
type AskedShards = Vec<(usize, tokio::task::Id)>;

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
    /// Matryoshka tier, asking every shard at once, in-process or remote,
    /// and return it re-sorted by the tier score. Every shard scores with
    /// the same node computation, so the layout never changes a score.
    /// Every candidate is scored in the tier's space or the call refuses
    /// by name: a Stage-1 score is never ranked among tier scores.
    /// `finish_deadline_us` (`0` = unbounded) bounds the call: each shard
    /// call carries the time left, and a deadline that passes refuses
    /// DEADLINE_EXCEEDED. The RPC applies no visibility and no read-version
    /// pin, so a caller passes only ids its request may see.
    pub async fn rescore_matryoshka_shortlist(
        &self,
        candidates: &[(u64, f32)],
        query: &[f32],
        target_dim: u32,
        finish_deadline_us: u64,
    ) -> Result<Vec<(u64, f32)>, Status> {
        let remaining = crate::turbo_bridge::remaining_deadline_duration(finish_deadline_us)?;
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let coordinator = self.request_snapshot().unwrap_or_else(|| self.clone());
        let request = crate::pb::RescoreMatryoshkaRequest {
            vector_field: coordinator.vector_field()?.to_string(),
            embedding_model: coordinator.embedding_model()?.to_string(),
            tier_dim: target_dim,
            query: query.to_vec(),
            doc_ids: candidates.iter().map(|&(id, _)| id).collect(),
        };
        let mut tasks = tokio::task::JoinSet::new();
        let mut asked = Vec::with_capacity(coordinator.node_addrs.len());
        for (shard, addr) in coordinator.node_addrs.iter().enumerate() {
            let mut link = coordinator.node_client(addr)?;
            let mut request = Request::new(request.clone());
            if let Some(remaining) =
                crate::turbo_bridge::remaining_deadline_duration(finish_deadline_us)?
            {
                request.set_timeout(remaining);
            }
            let mark = coordinator.shard_mark(shard);
            let task = tasks.spawn(async move {
                let reply = link.rescore_matryoshka(request).await;
                (shard, mark.noted(reply.map(tonic::Response::into_inner)))
            });
            asked.push((shard, task.id()));
        }
        let run = Self::replies_in_shard_order("Matryoshka rescoring", tasks, &asked);
        let replies =
            within_deadline("Matryoshka rescoring", finish_deadline_us, remaining, run).await?;
        let tier_scores: HashMap<u64, f32> = replies
            .into_values()
            .flat_map(|reply| reply.scores)
            .map(|scored| (scored.doc_id, scored.score))
            .collect();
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
        if field.is_empty() {
            return Err(Status::invalid_argument(
                "a SPLADE query requires a field: the indexed field whose SPLADE section is \
                 scored",
            ));
        }
        // A caller that holds pinned read versions also holds the shard
        // list they were read from; only an unpinned call takes the map's.
        let coordinator = match self.query_read_versions {
            Some(_) => self.clone(),
            None => self.request_snapshot().unwrap_or_else(|| self.clone()),
        };
        // A k past the wire range is over every max_k: check it at the
        // saturated value so the refusal names the limit it crossed.
        coordinator
            .knobs
            .check_depth(u32::try_from(k).unwrap_or(u32::MAX), "k")?;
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
        within_deadline("SPLADE query", finish_deadline_us, remaining, run).await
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
        let (mut field_known, mut splade_known) = (false, false);
        for (shard, reply) in Self::replies_in_shard_order("SPLADE scoring", tasks, &asked).await? {
            field_known |= reply.field_known;
            splade_known |= reply.splade_known;
            if StatsClaim::required(reply.stats_epoch, &reply.stats_incarnation)? != claims[shard] {
                return Err(Status::failed_precondition(
                    "query data changed during SPLADE scoring; restart the query",
                ));
            }
            known.merge_shard(shard, &[], &reply.filter_columns_known)?;
            merged.extend(reply.hits.into_iter().map(|hit| (hit.doc_id, hit.score)));
        }
        known.refuse_unknown(&filters)?;
        refuse_unscorable_field(query.field, field_known, splade_known)?;
        merged.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        merged.truncate(query.k);
        Ok(merged)
    }

    /// Every asked shard's reply, in shard order. A refusal is returned
    /// once every asked shard below it has replied: it is the lowest
    /// refusing shard's whichever shard answered first, and a shard above
    /// it that never answers cannot hold it back.
    async fn replies_in_shard_order<T: Send + 'static>(
        what: &str,
        mut tasks: tokio::task::JoinSet<ShardReply<T>>,
        asked: &[(usize, tokio::task::Id)],
    ) -> Result<BTreeMap<usize, T>, Status> {
        let mut answers = BTreeMap::new();
        while let Some(joined) = tasks.join_next_with_id().await {
            let (shard, answer) = match joined {
                Ok((_, reply)) => reply,
                // A task that died is its shard's refusal, so it takes its
                // place in shard order like any other refusal.
                Err(died) => {
                    let Some(&(shard, _)) = asked.iter().find(|(_, id)| *id == died.id()) else {
                        return Err(Status::internal(format!(
                            "{what}: a task no shard was asked by ended"
                        )));
                    };
                    let how = if died.is_panic() {
                        "panicked"
                    } else {
                        "was cancelled"
                    };
                    let refusal = format!("{what} on shard {shard} {how}");
                    (shard, Err(Status::internal(refusal)))
                }
            };
            answers.insert(shard, answer);
            for (shard, _) in asked {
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
    ) -> Result<(tokio::task::JoinSet<SpladeReply>, AskedShards), Status> {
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
            let mark = self.shard_mark(shard);
            let task = tasks.spawn(async move {
                let reply = link.score_splade(request).await;
                (shard, mark.noted(reply.map(tonic::Response::into_inner)))
            });
            asked.push((shard, task.id()));
        }
        Ok((tasks, asked))
    }
}

/// `run` bounded by the `remaining` time before `finish_deadline_us`:
/// a run that outlasts it, or one a shard server cut short at that
/// deadline (it answers CANCELLED), refuses DEADLINE_EXCEEDED.
async fn within_deadline<T>(
    what: &str,
    finish_deadline_us: u64,
    remaining: Option<std::time::Duration>,
    run: impl std::future::Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    let expired = || Status::deadline_exceeded(format!("{what} deadline expired"));
    let result = match remaining {
        Some(remaining) => tokio::time::timeout(remaining, run)
            .await
            .map_err(|_| expired())?,
        None => run.await,
    };
    if matches!(&result, Err(status) if status.code() == tonic::Code::Cancelled)
        && crate::turbo_bridge::remaining_deadline_duration(finish_deadline_us).is_err()
    {
        return Err(expired());
    }
    result
}

/// A field no asked shard indexes, or one no asked shard keeps a SPLADE
/// section for, has nothing to score: zero hits would read as "no
/// document matched". A field some shards lack is scored where it exists,
/// as a BM25 field is. Placement pruning never skips every shard (the mask
/// keeps shard 0 when it would), so at least one shard answers.
fn refuse_unscorable_field(
    field: &str,
    field_known: bool,
    splade_known: bool,
) -> Result<(), Status> {
    if !field_known {
        return Err(Status::invalid_argument(format!(
            "no shard indexes field {field:?}: a SPLADE query on it would report no hits. \
             Check the spelling, or the nodes' --bm25-fields."
        )));
    }
    if !splade_known {
        return Err(Status::invalid_argument(format!(
            "field {field:?} has no SPLADE section on any shard: a SPLADE query on it would \
             report no hits. Index SPLADE weights for it, or query it lexically."
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One shard task's end: a reply, a refusal, or a panic.
    #[derive(Clone, Copy)]
    enum End {
        Replies,
        Refuses,
        Panics,
    }

    async fn end(shard: usize, how: End) -> SpladeReply {
        match how {
            End::Replies => (shard, Ok(crate::pb::ScoreSpladeResponse::default())),
            End::Refuses => (
                shard,
                Err(Status::data_loss(format!("shard {shard} refuses"))),
            ),
            End::Panics => panic!("the shard {shard} task dies"),
        }
    }

    async fn replies(ends: [End; 3]) -> Result<usize, Status> {
        let mut tasks = tokio::task::JoinSet::new();
        let mut asked = Vec::new();
        for (shard, how) in ends.into_iter().enumerate() {
            asked.push((shard, tasks.spawn(end(shard, how)).id()));
        }
        CoordinatorServiceImpl::replies_in_shard_order("SPLADE scoring", tasks, &asked)
            .await
            .map(|replies| replies.len())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn a_dead_shard_task_is_that_shards_refusal_in_shard_order() {
        use End::*;
        // Many rounds, so the tasks end in different orders.
        for _ in 0..64 {
            let lowest = replies([Refuses, Panics, Refuses]).await.unwrap_err();
            assert_eq!(lowest.code(), tonic::Code::DataLoss, "{}", lowest.message());
            assert_eq!(lowest.message(), "shard 0 refuses");
            let died = replies([Replies, Panics, Refuses]).await.unwrap_err();
            assert_eq!(died.code(), tonic::Code::Internal, "{}", died.message());
            assert_eq!(died.message(), "SPLADE scoring on shard 1 panicked");
            assert_eq!(replies([Replies, Replies, Replies]).await.unwrap(), 3);
        }
    }

    /// A principal's quota refuses an oversized SPLADE k the way every
    /// other depth does: RESOURCE_EXHAUSTED naming the principal.
    #[tokio::test]
    async fn a_principal_quota_refuses_splade_k_as_resource_exhausted() {
        let capped = super::CoordinatorServiceImpl::new(vec!["http://127.0.0.1:1".into()])
            .with_max_k(100)
            .with_principal_max_k("capped".into(), 2);
        let error = capped
            .score_splade("missing", &[], 0.0, 3, "")
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            tonic::Code::ResourceExhausted,
            "{}",
            error.message()
        );
        assert!(
            error.message().contains("\"capped\"") && error.message().contains("max_k=2"),
            "{}",
            error.message()
        );
    }
}
