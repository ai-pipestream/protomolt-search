//! Composed vector routes: backend discovery and sparse scoring.

use tonic::{Request, Response, Status};

use crate::metrics::Route;
use crate::pb::QueryStage;
use crate::stats_identity::StatsClaim;

use super::fanout::{fan_out, fan_out_claimed, same_requests};
use super::first_reads::{ask_children, tell_parent, Terms};
use super::merge_util::{by_score_then_id, merge_known, route_ids};
use super::{grpc_timeout, RelayService};

/// The children's vector backends as one: static provider identity and
/// configuration must match child for child while dynamic execution regime
/// capabilities intersect across children, rows and leaf shards sum with
/// checked arithmetic, and an unconfigured child refuses by name.
pub fn merge_vector_backend(
    children: &[String],
    reports: &[crate::pb::GetVectorBackendResponse],
) -> Result<crate::pb::GetVectorBackendResponse, Status> {
    let Some(first) = reports.first() else {
        return Err(Status::failed_precondition(
            "relay: a relay coordinator has no children",
        ));
    };
    let name = |shard: usize| children.get(shard).map_or("", String::as_str);
    let Some(first_desc) = first.descriptor.as_ref() else {
        return Err(unconfigured_child_error(0, name(0)));
    };
    let mut num_vectors: u64 = 0;
    let mut deleted_docs: u64 = 0;
    let mut state_hash = turbo_sha256::Sha256::new();
    state_hash.update(b"relay-vector-state-v1");
    for (shard, report) in reports.iter().enumerate() {
        check_child_backend(shard, name(shard), name(0), first_desc, first, report)?;
        num_vectors = num_vectors.checked_add(report.num_vectors).ok_or_else(|| {
            Status::failed_precondition(format!(
                "relay: child {shard} ({}) overflows the summed vector count",
                name(shard)
            ))
        })?;
        deleted_docs = deleted_docs
            .checked_add(report.deleted_docs)
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "relay: child {shard} ({}) overflows the summed deleted_docs count",
                    name(shard)
                ))
            })?;
        fold_child_mutation_state(&mut state_hash, shard, name(shard), report)?;
    }
    let mut merged_descriptor = first_desc.clone();
    merged_descriptor.capabilities = intersect_capabilities(first_desc, reports);
    Ok(crate::pb::GetVectorBackendResponse {
        descriptor: Some(merged_descriptor),
        config: first.config.clone(),
        num_vectors,
        host: uniform_child_host(reports),
        deleted_docs,
        wal_generation: reports.iter().map(|r| r.wal_generation).max().unwrap_or(0),
        wal_high_watermark: reports
            .iter()
            .fold(0u64, |acc, r| acc.wrapping_add(r.wal_high_watermark)),
        stats_epoch: reports
            .iter()
            .fold(0u64, |acc, r| acc.wrapping_add(r.stats_epoch)),
        stats_incarnation: state_hash.finish().0.to_vec(),
        leaf_shards: summed_leaf_shards(children, reports)?,
        vector_embedding: uniform_embedding(children, reports)?,
        // A relay answers for several shards and is none of them.
        shard: None,
        // The token is the relay's to give, not the children's.
        read_epoch: 0,
        read_incarnation: Vec::new(),
        coverage: None,
        issues: Vec::new(),
    })
}

/// The leaf shards a relay answers for: its children's, summed. A child
/// that reports none is refused by name, as a node reports itself.
fn summed_leaf_shards(
    children: &[String],
    reports: &[crate::pb::GetVectorBackendResponse],
) -> Result<u32, Status> {
    let mut leaves: u32 = 0;
    for (shard, report) in reports.iter().enumerate() {
        let name = children.get(shard).map_or("", String::as_str);
        if report.leaf_shards == 0 {
            return Err(Status::failed_precondition(format!(
                "relay: child {shard} ({name}) reports no leaf shards"
            )));
        }
        leaves = leaves.checked_add(report.leaf_shards).ok_or_else(|| {
            Status::failed_precondition(format!(
                "relay: child {shard} ({name}) overflows the summed leaf shard count"
            ))
        })?;
    }
    Ok(leaves)
}

/// Propagate the child host profile when every child reports an identical
/// profiled host; mixed or unprofiled children report `None` so
/// `OptimizeDensePolicy` refuses and `AUTO` fails closed.
fn uniform_child_host(
    reports: &[crate::pb::GetVectorBackendResponse],
) -> Option<crate::pb::DenseHostProfile> {
    let first = reports.first()?.host.as_ref()?;
    if !crate::dense_policy::is_profiled_host(first) {
        return None;
    }
    let norm = crate::dense_policy::normalize_host(first);
    reports[1..]
        .iter()
        .all(|r| {
            r.host
                .as_ref()
                .is_some_and(|ch| crate::dense_policy::normalize_host(ch) == norm)
        })
        .then_some(norm)
}

/// The one embedding the children hold. A child that holds no vectors and
/// states no embedding (a reshard child before its bind) adds no vector, so
/// it does not count; any other pair that differs is refused by name.
fn uniform_embedding(
    children: &[String],
    reports: &[crate::pb::GetVectorBackendResponse],
) -> Result<Option<crate::pb::VectorEmbedding>, Status> {
    let name = |shard: usize| children.get(shard).map_or("", String::as_str);
    let named = |e: Option<&crate::pb::VectorEmbedding>| {
        e.map_or("no embedding".to_string(), crate::mapped_vector::describe)
    };
    let mut held: Option<(usize, Option<&crate::pb::VectorEmbedding>)> = None;
    for (shard, report) in reports.iter().enumerate() {
        let seen = report.vector_embedding.as_ref();
        if seen.is_none() && report.num_vectors == 0 {
            continue;
        }
        match held {
            Some((_, first)) if first == seen => {}
            Some((at, first)) => {
                return Err(Status::failed_precondition(format!(
                    "relay: child {shard} ({}) holds {}, but child {at} ({}) holds {}; a relay \
                     presents one embedding",
                    name(shard),
                    named(seen),
                    name(at),
                    named(first)
                )))
            }
            None => held = Some((shard, seen)),
        }
    }
    Ok(held.and_then(|(_, embedding)| embedding.cloned()))
}

fn unconfigured_child_error(shard: usize, child_name: &str) -> Status {
    Status::failed_precondition(format!(
        "relay: child {shard} ({child_name}) has no vector backend configured; a relay answers \
         for configured children only"
    ))
}

fn check_child_backend(
    shard: usize,
    child_name: &str,
    first_name: &str,
    first_desc: &crate::pb::VectorBackendDescriptor,
    first: &crate::pb::GetVectorBackendResponse,
    report: &crate::pb::GetVectorBackendResponse,
) -> Result<(), Status> {
    let Some(desc) = report.descriptor.as_ref() else {
        return Err(unconfigured_child_error(shard, child_name));
    };
    if !same_descriptor_identity(desc, first_desc) {
        return Err(Status::failed_precondition(format!(
            "relay: child {shard} ({child_name}) advertises a different vector backend descriptor \
             than child 0 ({first_name}); a relay presents one provider identity"
        )));
    }
    if report.config != first.config {
        return Err(Status::failed_precondition(format!(
            "relay: child {shard} ({child_name}) runs a different vector backend configuration \
             than child 0 ({first_name}); a relay presents one provider identity"
        )));
    }
    Ok(())
}

fn same_descriptor_identity(
    a: &crate::pb::VectorBackendDescriptor,
    b: &crate::pb::VectorBackendDescriptor,
) -> bool {
    let exhaustive_cap = |d: &crate::pb::VectorBackendDescriptor| {
        d.quality_contract == crate::pb::VectorQualityContract::ExhaustiveNativeScore as i32
            && d.capabilities.iter().any(|c| c == "exhaustive_completion")
    };
    a.backend_kind == b.backend_kind
        && a.backend_version == b.backend_version
        && a.dim == b.dim
        && a.bits_per_dimension == b.bits_per_dimension
        && a.metric == b.metric
        && a.score_direction == b.score_direction
        && a.scoring_fingerprint == b.scoring_fingerprint
        && a.quality_contract == b.quality_contract
        && exhaustive_cap(a) == exhaustive_cap(b)
}

fn intersect_capabilities(
    first_desc: &crate::pb::VectorBackendDescriptor,
    reports: &[crate::pb::GetVectorBackendResponse],
) -> Vec<String> {
    let mut capabilities = Vec::with_capacity(first_desc.capabilities.len());
    for cap in &first_desc.capabilities {
        let shared = !capabilities.contains(cap)
            && reports.iter().all(|r| {
                r.descriptor
                    .as_ref()
                    .is_some_and(|d| d.capabilities.contains(cap))
            });
        if shared {
            capabilities.push(cap.clone());
        }
    }
    capabilities
}

fn fold_child_mutation_state(
    hasher: &mut turbo_sha256::Sha256,
    shard: usize,
    child_name: &str,
    report: &crate::pb::GetVectorBackendResponse,
) -> Result<(), Status> {
    if report.stats_incarnation.is_empty() {
        return Err(Status::failed_precondition(format!(
            "relay: child {shard} ({child_name}) reported an empty stats_incarnation"
        )));
    }
    hasher.update(&(shard as u64).to_le_bytes());
    hasher.update(&report.num_vectors.to_le_bytes());
    hasher.update(&report.deleted_docs.to_le_bytes());
    hasher.update(&report.wal_generation.to_le_bytes());
    hasher.update(&report.wal_high_watermark.to_le_bytes());
    hasher.update(&report.stats_epoch.to_le_bytes());
    hasher.update(&(report.stats_incarnation.len() as u64).to_le_bytes());
    hasher.update(&report.stats_incarnation);
    Ok(())
}

impl RelayService {
    /// The children's provider identity as the one shard the parent
    /// sees: the root's dense preflight asks each shard for it before a
    /// public query scores anything, so a relay answers with the
    /// descriptor and configuration its children share, rows and leaf
    /// shards summed, and refuses by name when a child differs. It keeps
    /// each child's leaf shards, the count its coverage gives a child it
    /// loses as a whole.
    pub(super) async fn handle_get_vector_backend(
        &self,
        request: Request<crate::pb::GetVectorBackendRequest>,
    ) -> Result<Response<crate::pb::GetVectorBackendResponse>, Status> {
        let timeout = grpc_timeout(request.metadata());
        let (pinned, frozen, children) = self.pin_children()?;
        let req = request.into_inner();
        let terms = Terms {
            allow_partial: req.allow_partial_results,
            caller_timeout_ms: req.caller_timeout_ms,
            timeout,
            left_out: &req.left_out,
        };
        let relaying = terms.applied_to(frozen);
        let request = crate::pb::GetVectorBackendRequest {
            caller_timeout_ms: Some(relaying.fanout_timeout_ms()),
            ..req.clone()
        };
        let shares = ask_children(
            &relaying,
            same_requests(&request, children.len()),
            "vector backend",
            QueryStage::Admission,
            |mut link, request| async move { link.get_vector_backend(request).await },
        )
        .await?;
        let (named, reports): (Vec<String>, Vec<_>) = shares
            .iter()
            .map(|(child, report)| (children[*child].clone(), report.clone()))
            .unzip();
        let mut merged = merge_vector_backend(&named, &reports)?;
        for (child, report) in &shares {
            relaying.note_leaf_shards(*child, report)?;
        }
        merged.leaf_shards = relaying.leaf_shards_below();
        self.still_current(&pinned, "GetVectorBackend")?;
        // What only some of the children answer describes no version of all.
        if shares.len() == children.len() && reports.iter().all(|report| report.read_epoch != 0) {
            let reads = reports
                .iter()
                .map(|report| StatsClaim::required(report.read_epoch, &report.read_incarnation))
                .collect::<Result<_, _>>()?;
            merged.read_epoch = self.allocate_token(&pinned, children, reads)?;
            merged.read_incarnation = self.stats_incarnation.bytes()?;
        }
        tell_parent(&relaying, &mut merged, req.allow_partial_results)?;
        Ok(Response::new(merged))
    }

    pub(super) async fn handle_score_splade(
        &self,
        request: Request<crate::pb::ScoreSpladeRequest>,
    ) -> Result<Response<crate::pb::ScoreSpladeResponse>, Status> {
        crate::metrics::timed(Route::ScoreSplade, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            if let Some(f) = req.filter.as_ref() {
                crate::filter::validate_filter(f)?;
            }
            let opened = self.open_children(
                "ScoreSplade",
                req.visibility.as_ref(),
                req.expected_stats_epoch,
                &req.expected_stats_incarnation,
            )?;
            let shares: Vec<crate::pb::ScoreSpladeResponse> = fan_out_claimed(
                &opened,
                &req,
                |child, claim| {
                    child.expected_stats_epoch = claim.epoch;
                    child.expected_stats_incarnation = claim.incarnation();
                },
                timeout,
                "score_splade",
                |mut link, request| async move { link.score_splade(request).await },
            )
            .await?;
            let mut merged = merge_splade_shares(&req, &shares)?;
            let receipt = self.read_receipt(
                &opened.pinned,
                opened.children.clone(),
                req.visibility.as_ref(),
                Some(&opened.claims),
                &shares,
            )?;
            merged.stats_epoch = receipt.stats_epoch;
            merged.stats_incarnation = receipt.stats_incarnation;
            merged.visibility_fingerprint = receipt.visibility_fingerprint;
            merged.visibility_columns_known = receipt.visibility_columns_known;
            self.still_current(&opened.pinned, "ScoreSplade")?;
            Ok(Response::new(merged))
        })
        .await
    }
}

/// The children's sparse scores as one shard's: hits ranked score
/// descending then id ascending and cut to `k`, counters summed, the
/// filter flags ORed, and the final floor the k-th score (or the
/// request's floor when fewer than `k` matched).
fn merge_splade_shares(
    req: &crate::pb::ScoreSpladeRequest,
    shares: &[crate::pb::ScoreSpladeResponse],
) -> Result<crate::pb::ScoreSpladeResponse, Status> {
    let mut merged = crate::pb::ScoreSpladeResponse::default();
    let mut filter_known = None;
    let k = req.k as usize;
    for (shard, share) in shares.iter().enumerate() {
        merge_known(
            "filter-leaf",
            shard,
            &mut filter_known,
            &share.filter_columns_known,
        )?;
        merged.field_known |= share.field_known;
        merged.splade_known |= share.splade_known;
        merged.blocks_visited = merged.blocks_visited.saturating_add(share.blocks_visited);
        merged.blocks_skipped = merged.blocks_skipped.saturating_add(share.blocks_skipped);
        merged.postings_scored = merged.postings_scored.saturating_add(share.postings_scored);
        merged.hits.extend(share.hits.iter().copied());
    }
    merged
        .hits
        .sort_unstable_by(|a, b| by_score_then_id((a.score, a.doc_id), (b.score, b.doc_id)));
    if k > 0 && merged.hits.len() > k {
        merged.hits.truncate(k);
    } else if k == 0 {
        merged.hits.clear();
    }
    let floor = req.initial_floor.max(0.0);
    merged.final_floor = match merged.hits.last() {
        Some(last) if k > 0 && merged.hits.len() == k => last.score.max(floor),
        _ => floor,
    };
    merged.filter_columns_known = filter_known.unwrap_or_default();
    Ok(merged)
}

impl RelayService {
    /// Each id goes to the child whose slot range holds it, as for
    /// `GetDocuments`; a child asked for none is not asked. Children hold
    /// disjoint rows, so their scores merge into one list in the order a
    /// single shard gives: best first, ties by ascending id.
    pub(super) async fn handle_rescore_matryoshka(
        &self,
        request: Request<crate::pb::RescoreMatryoshkaRequest>,
    ) -> Result<Response<crate::pb::RescoreMatryoshkaResponse>, Status> {
        crate::metrics::timed(Route::RescoreMatryoshka, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            let opened = self.open_children("RescoreMatryoshka", None, 0, &[])?;
            let ranges = self
                .ranges_of(&opened.frozen, &opened.children, timeout)
                .await?;
            let requests = route_ids(&ranges, &req.doc_ids)?
                .into_iter()
                .map(|doc_ids| {
                    (!doc_ids.is_empty()).then(|| crate::pb::RescoreMatryoshkaRequest {
                        vector_field: req.vector_field.clone(),
                        embedding_model: req.embedding_model.clone(),
                        tier_dim: req.tier_dim,
                        query: req.query.clone(),
                        doc_ids,
                    })
                })
                .collect();
            let shares = fan_out(
                &opened.frozen,
                &opened.children,
                requests,
                timeout,
                "rescore matryoshka",
                |mut link, request| async move { link.rescore_matryoshka(request).await },
            )
            .await?;
            let mut scores: Vec<crate::pb::MatryoshkaScore> = shares
                .into_iter()
                .flat_map(|(_, share)| share.scores)
                .collect();
            scores.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.doc_id.cmp(&b.doc_id)));
            self.still_current(&opened.pinned, "RescoreMatryoshka")?;
            Ok(Response::new(crate::pb::RescoreMatryoshkaResponse {
                scores,
            }))
        })
        .await
    }
}

#[cfg(test)]
#[path = "vector_tests.rs"]
mod tests;
