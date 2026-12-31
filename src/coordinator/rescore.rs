//! Vector and BM25 rescoring over selected documents.

use std::collections::HashSet;

use super::lexical_leg::LexicalLeg;
use super::*;
use crate::pb::QueryStage;

impl CoordinatorServiceImpl {
    /// Candidate-scoped vector scoring fan-out: `VectorRescore` on
    /// every shard that owns candidates, merged into doc -> score.
    pub(super) async fn fanout_vector_rescore(
        &self,
        vector: &[f32],
        by_shard: HashMap<u32, Vec<u64>>,
        field: &str,
        model: &str,
    ) -> Result<HashMap<u64, f32>, Status> {
        self.for_vector_field(field, model)?
            .check_clustered_field()?;
        if self.has_clustered_vectors() && self.scoped_vector_scan() {
            return Err(Status::failed_precondition(
                "scoped vector scoring requires a product-node field binding",
            ));
        }
        #[cfg(feature = "net")]
        if let Some(clustered) = &self.clustered_vectors {
            let ids: Vec<u64> = by_shard.values().flatten().copied().collect();
            return self
                .clustered_vector_scores(clustered, vector, &ids, "vector rescore")
                .await;
        }
        if self.query_read_versions.is_none() {
            let (pinned, _) = self.pin_whole_read(self.ruled_out.as_deref()).await?;
            return Box::pin(pinned.fanout_vector_rescore(vector, by_shard, field, model)).await;
        }
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut visibility_known = vec![false; scope.column_count()];
        let mut by_shard = by_shard;
        let ruled_out = self.ruled_out.as_deref();
        let skipped = |shard: usize| ruled_out.is_some_and(|mask| mask.skipped[shard]);
        // An empty pool still asks every shard of the scan, so each checks the name.
        if self.scoped_vector_scan() || by_shard.is_empty() {
            let asked = (0..self.node_addrs.len()).filter(|shard| !self.shard_lost(*shard));
            for shard in asked.filter(|shard| !skipped(*shard)) {
                by_shard.entry(shard as u32).or_default();
            }
        }
        let tasks = self.spawn_vector_rescores(vector, by_shard, field, model)?;
        let mut scores = HashMap::new();
        let mut held_binding = None;
        for (shard, requested, task) in tasks {
            let answer = task
                .await
                .map_err(|e| Status::internal(format!("vector rescore task failed: {e}")))?;
            let Some(response) = self.wanted_answer(shard, answer, &mut None)? else {
                continue;
            };
            Self::check_vector_binding(field, response.vector_binding.as_ref(), &mut held_binding)?;
            self.check_read_view(shard, &scope, &response, &mut visibility_known)?;
            for hit in response.hits {
                if !requested.contains(&hit.doc_id)
                    || !hit.score.is_finite()
                    || scores.insert(hit.doc_id, hit.score).is_some()
                {
                    return Err(Status::failed_precondition(
                        "vector rescore returned an unrequested, duplicate or invalid score",
                    ));
                }
            }
        }
        self.check_visibility_columns(&visibility_known)?;
        Ok(scores)
    }

    /// Candidate-scoped BM25 fan-out (the cascade phase-2 seam),
    /// reduced to doc -> score. Docs absent from the response match no
    /// query term, or miss the leg's phrase, and score exactly 0.
    pub(super) async fn fanout_bm25_rescore_scores(
        &self,
        lexical: &LexicalLeg,
        claims: &[StatsClaim],
        by_shard: HashMap<u32, Vec<u64>>,
        score_stages: &[crate::pb::ScoreStage],
    ) -> Result<HashMap<u64, f32>, Status> {
        let (scores, _) = self
            .bm25_rescore_round(lexical, claims, &by_shard, score_stages)
            .await?;
        Ok(scores
            .into_iter()
            .map(|(id, score)| (id, score as f32))
            .collect())
    }

    /// Candidate-scoped lexical scoring shared by decomposed, cascade and
    /// legacy boosts. Admission precedes scoring; every result carries the
    /// authority view and the same physical claim as its global statistics.
    pub(super) async fn bm25_rescore_round(
        &self,
        lexical: &LexicalLeg,
        claims: &[StatsClaim],
        by_shard: &HashMap<u32, Vec<u64>>,
        score_stages: &[crate::pb::ScoreStage],
    ) -> Result<RescoredRows, Status> {
        let scored = self.bm25_rescore_or_loss(lexical, claims, by_shard, score_stages, None);
        let lost = || Status::internal("a BM25 rescore that needs every shard went on without one");
        scored.await?.ok_or_else(lost)
    }

    /// As [`Self::bm25_rescore_round`], for a route that can begin again when it
    /// names the filters of its `pool`. A shard that fails, or a node below a relay
    /// that does, is then lost to the request when that allows it, and the answer is
    /// None: the rows to score may be of the one that is gone.
    pub(super) async fn bm25_rescore_or_loss(
        &self,
        lexical: &LexicalLeg,
        claims: &[StatsClaim],
        by_shard: &HashMap<u32, Vec<u64>>,
        score_stages: &[crate::pb::ScoreStage],
        pool: Option<&RequestFilters>,
    ) -> Result<Option<RescoredRows>, Status> {
        if let Some(fields) = &self.field_permissions {
            fields.lexical_scores(score_stages)?;
        }
        if claims.len() != self.node_addrs.len() {
            return Err(Status::failed_precondition(
                "BM25 rescore needs the complete statistics read set",
            ));
        }
        let mut by_shard = by_shard.clone();
        let ruled_out = self.ruled_out.as_deref();
        let all = self.document_visibility.is_some() || !score_stages.is_empty();
        for shard in (0..self.node_addrs.len()).filter(|shard| !self.shard_lost(*shard)) {
            // Empty owners still acknowledge authority and stage columns. One
            // whose rows are not named also tells that it was not written to
            // since it was counted: its share is in every score.
            let skipped = ruled_out.is_some_and(|mask| mask.skipped[shard]);
            if all || (!skipped && claims[shard].as_of().is_none()) {
                by_shard.entry(shard as u32).or_default();
            }
        }
        let tasks = self.spawn_bm25_rescores(lexical, claims, by_shard, score_stages, pool)?;
        let scored = self.collect_bm25_rescores(tasks, claims, score_stages, pool.is_some());
        let unasked = self.check_unasked_shards(ruled_out, claims);
        let (scored, ()) = tokio::try_join!(scored, unasked)?;
        let Some((found, known, away)) = scored else {
            return Ok(None);
        };
        self.known_without(known.map(|()| found), away).map(Some)
    }

    /// The candidates' scores with each asked shard's time and scored rows, and
    /// whether the shards know the columns of `score_stages`, beside the error
    /// of one this request goes on without. None when `partly` and one was lost.
    async fn collect_bm25_rescores(
        &self,
        tasks: Vec<(u32, HashSet<u64>, Bm25RescoreTask)>,
        claims: &[StatsClaim],
        score_stages: &[crate::pb::ScoreStage],
        partly: bool,
    ) -> Result<Option<(RescoredRows, Result<(), Status>, Option<Status>)>, Status> {
        let losses = self.losses();
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut visibility_known = vec![false; scope.column_count()];
        let mut scores = HashMap::new();
        let mut debug = HashMap::new();
        let mut stage_known = vec![false; score_stages.len()];
        let mut away = None;
        for (shard, requested, task) in tasks {
            let (elapsed, answer) = task
                .await
                .map_err(|error| Status::internal(format!("BM25 rescore task failed: {error}")))?;
            let answer = self
                .wanted_answer(shard as usize, answer, &mut away)
                .and_then(|answer| {
                    if let Some(scored) = &answer {
                        self.scored_every_node(shard as usize, scored)?;
                    }
                    Ok(answer)
                });
            let mut response = match answer {
                Ok(Some(response)) => response,
                Ok(None) => continue,
                Err(error)
                    if partly
                        && self.lose_shard(shard as usize, QueryStage::Hybrid, &error, elapsed) =>
                {
                    continue
                }
                Err(error) => return Err(error),
            };
            let told = (
                response.coverage.take(),
                std::mem::take(&mut response.issues),
            );
            self.round_told(shard as usize, told.0, told.1)?;
            let claim =
                self.check_read_view(shard as usize, &scope, &response, &mut visibility_known)?;
            if claim != claims[shard as usize] {
                return Err(Status::failed_precondition(
                    "BM25 rescore changed its statistics read version",
                ));
            }
            if response.stage_columns_known.len() != stage_known.len() {
                return Err(Status::failed_precondition(
                    "BM25 rescore stage-column handshake has the wrong length",
                ));
            }
            for (held, present) in stage_known.iter_mut().zip(&response.stage_columns_known) {
                *held |= present;
            }
            let rpc_ms = elapsed.as_secs_f32() * 1e3;
            debug.insert(shard, (rpc_ms, response.hits.len() as u32));
            merge_bm25_rescore_hits(&mut scores, &requested, response.hits)?;
        }
        if partly && self.losses() != losses {
            return Ok(None);
        }
        self.check_visibility_columns(&visibility_known)?;
        let known = refuse_unknown_stage_columns(score_stages, stage_known);
        Ok(Some(((scores, debug), known, away)))
    }

    fn spawn_vector_rescores(
        &self,
        vector: &[f32],
        by_shard: HashMap<u32, Vec<u64>>,
        field: &str,
        model: &str,
    ) -> Result<Vec<(usize, HashSet<u64>, VectorRescoreTask)>, Status> {
        let mut tasks = Vec::with_capacity(by_shard.len());
        let deadline = self.fanout_deadline();
        for (shard, ids) in by_shard {
            let claim = self.query_read_versions.as_ref().expect("pinned reads")[shard as usize];
            let requested: HashSet<u64> = ids.iter().copied().collect();
            let request = VectorRescoreRequest {
                field: field.into(),
                embedding_model: model.into(),
                visibility: self.document_visibility.clone(),
                expected_stats_epoch: claim.epoch,
                expected_stats_incarnation: claim.incarnation(),
                as_of: claim.as_of(),
                vector: vector.to_vec(),
                candidate_ids: ids,
                left_out: self.left_out(shard as usize),
            };
            let mut client = self.node_client(&self.node_addrs[shard as usize])?;
            let shard = shard as usize;
            let asked = self.shard_call_if_heard(shard, deadline);
            tasks.push((
                shard,
                requested,
                tokio::spawn(async move {
                    let call = client.vector_rescore(request);
                    asked.answer("vector rescore", call).await
                }),
            ));
        }
        Ok(tasks)
    }

    fn spawn_bm25_rescores(
        &self,
        lexical: &LexicalLeg,
        claims: &[StatsClaim],
        by_shard: HashMap<u32, Vec<u64>>,
        score_stages: &[crate::pb::ScoreStage],
        pool: Option<&RequestFilters>,
    ) -> Result<Vec<(u32, HashSet<u64>, Bm25RescoreTask)>, Status> {
        let ruled_out = self.ruled_out.as_deref();
        let mut tasks = Vec::with_capacity(by_shard.len());
        let deadline = self.fanout_deadline();
        // The scan waited for these and then went to their replicas. The search begins
        // again at those, which another wait for the primary would only put off. A relay
        // that scanned without a silent node knows of it, and scores the rest at once.
        let silent = pool.map_or_else(Vec::new, |_| self.replicas_first());
        for (shard, ids) in by_shard {
            let node = self.node_addrs.get(shard as usize).ok_or_else(|| {
                Status::failed_precondition("BM25 rescore candidate owner is outside the read set")
            })?;
            let requested: HashSet<u64> = ids.iter().copied().collect();
            let request = Bm25RescoreRequest {
                analysis_fingerprint: lexical.analysis_fingerprint,
                field: lexical.field.clone(),
                terms: lexical.terms.clone(),
                phrase: lexical.phrase.clone(),
                global_doc_count: lexical.global.doc_count,
                global_total_doc_length: lexical.global.total_doc_length,
                global_doc_frequencies: lexical.global.dfs.clone(),
                candidate_ids: ids,
                k1: self.bm25_params.k1 as f32,
                b: self.bm25_params.b as f32,
                expected_stats_epoch: claims[shard as usize].epoch,
                expected_stats_incarnation: claims[shard as usize].incarnation(),
                as_of: claims[shard as usize].as_of(),
                score_stages: score_stages.to_vec(),
                visibility: self.document_visibility.clone(),
                left_out: self.scan_left_out(shard as usize),
                // The pool of a clustered provider has rows of every shard, those
                // below a relay among them, so there the relay answers for all.
                allow_partial_results: pool.is_some()
                    && !self.has_clustered_vectors()
                    && self.may_list_partly(shard as usize),
                caller_timeout_ms: Some(self.fanout_timeout_ms()),
                filter: pool.and_then(|filters| {
                    Self::shard_filter_tree(filters, ruled_out, shard as usize)
                }),
            };
            let mut client = self.node_client(node)?;
            let silent = silent.contains(&shard);
            let shard = shard as usize;
            let scope = self.request_scope.as_ref();
            let silent = silent && scope.is_some_and(|it| it.gave_nothing_in_time(shard, node));
            let asked = self.shard_call_if_heard(shard, deadline);
            tasks.push((
                shard as u32,
                requested,
                tokio::spawn(async move {
                    let started = std::time::Instant::now();
                    let call = async {
                        match silent {
                            true => Err(Status::deadline_exceeded(
                                "the shard was silent in the scan of this search",
                            )),
                            false => client.bm25_rescore(request).await,
                        }
                    };
                    let answer = asked.answer("BM25 rescore", call).await;
                    (started.elapsed(), answer)
                }),
            ));
        }
        Ok(tasks)
    }

    /// Score `ids` on the clustered provider, which owns every vector. A row
    /// that the provider does not have, or knows under another id, has no
    /// score. `stage` names the read when it is refused.
    #[cfg(feature = "net")]
    pub(super) async fn clustered_vector_scores(
        &self,
        clustered: &ClusteredTurboVecBackend,
        vector: &[f32],
        ids: &[u64],
        stage: &str,
    ) -> Result<HashMap<u64, f32>, Status> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let ids = self.rows_the_backend_has(ids, stage).await?;
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let count = u32::try_from(ids.len()).map_err(|_| {
            Status::resource_exhausted(format!("the {stage} has more rows than fit in a u32"))
        })?;
        let allowed = Some(ClusteredLabelFilter::Labels(ids));
        let response = clustered
            .search(vector.to_vec(), count, allowed, None, false)
            .await?;
        let [result] = response.results.as_slice() else {
            return Err(Status::internal(format!(
                "clustered TurboVec returned {} results for one {stage}",
                response.results.len()
            )));
        };
        let labelled = result.neighbours.iter().map(|neighbour| {
            let label = neighbour.label.ok_or_else(|| {
                Status::failed_precondition(format!(
                    "clustered TurboVec returned an unlabelled row for a {stage}"
                ))
            })?;
            Ok((label, neighbour.score))
        });
        labelled.collect()
    }
}

type VectorRescoreTask = tokio::task::JoinHandle<Result<crate::pb::VectorRescoreResponse, Status>>;
/// The scores of candidates, and each asked shard's time and scored rows.
pub(super) type RescoredRows = (HashMap<u64, f64>, HashMap<u32, (f32, u32)>);
/// How long a shard took, and its answer.
type Bm25RescoreTask =
    tokio::task::JoinHandle<(Duration, Result<crate::pb::Bm25RescoreResponse, Status>)>;

fn merge_bm25_rescore_hits(
    scores: &mut HashMap<u64, f64>,
    requested: &HashSet<u64>,
    hits: Vec<crate::pb::Bm25Hit>,
) -> Result<(), Status> {
    for hit in hits {
        if !requested.contains(&hit.doc_id)
            || !hit.score.is_finite()
            || scores.insert(hit.doc_id, f64::from(hit.score)).is_some()
        {
            return Err(Status::failed_precondition(
                "BM25 rescore returned an unrequested, duplicate or nonfinite score",
            ));
        }
    }
    Ok(())
}

fn refuse_unknown_stage_columns(
    score_stages: &[crate::pb::ScoreStage],
    stage_known: Vec<bool>,
) -> Result<(), Status> {
    for (stage, known) in score_stages.iter().zip(stage_known) {
        if !known {
            return Err(Status::invalid_argument(format!(
                "no shard has numeric column {}: the score stage would be a silent no-op",
                stage.column,
            )));
        }
    }
    Ok(())
}
