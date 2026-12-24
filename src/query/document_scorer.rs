//! How document mode scores the chunks outside the pool: through the
//! selection leaves' own candidate seams, which emit the same scores a
//! full search does.

use std::collections::HashMap;

use tonic::Status;

use super::refuse;
use super::run::Run;
use super::selection::{Shape, Strategy};
use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::{AnalysisSpec, DenseQuery, LexicalQuery, QueryHit, QuerySignal};

/// A dense leaf, scored with the provider's native scores.
pub(super) struct DenseLeg<'a> {
    id: &'a str,
    vector: &'a [f32],
    field: &'a str,
    model: &'a str,
}

/// A plain lexical leaf, scored with global BM25 statistics.
pub(super) struct LexicalLeg<'a> {
    id: &'a str,
    text: String,
    analysis: Option<AnalysisSpec>,
}

/// The selection's scoring leaves.
pub(super) enum ChunkScorer<'a> {
    Dense(DenseLeg<'a>),
    Lexical(LexicalLeg<'a>),
    /// A fused two-leaf composite: chunks outside the pool get each leg's
    /// signal but no fused score, which fusion defines only inside the
    /// pool.
    Hybrid(DenseLeg<'a>, LexicalLeg<'a>),
}

/// The leaf scores of one page's chunks.
pub(super) struct ChunkScores {
    legs: Vec<(String, HashMap<u64, f32>)>,
    fused: bool,
}

impl<'a> ChunkScorer<'a> {
    /// The scorer of the selection `run` executes, or a refusal naming
    /// why its chunks outside the pool cannot be scored.
    pub(super) fn of(run: &Run<'a>) -> Result<Self, Status> {
        let selection: &'a super::selection::Plan<'a> = run.base.plan;
        match &selection.shape {
            Shape::Dense { id, query } => Ok(Self::Dense(dense_leg(run, id, query)?)),
            Shape::Lexical { id, query } => Ok(Self::Lexical(lexical_leg(run, id, query)?)),
            Shape::Composite {
                dense_id,
                dense,
                lexical_id,
                lexical,
                strategy,
            } => {
                if matches!(strategy, Strategy::Cascade) {
                    return Err(refuse(
                        "document mode is not served on a cascade: a chunk outside the pool \
                         never passed the cascade's gate",
                    ));
                }
                Ok(Self::Hybrid(
                    dense_leg(run, dense_id, dense)?,
                    lexical_leg(run, lexical_id, lexical)?,
                ))
            }
            Shape::Browse => unreachable!("a collapse refuses a browse first"),
        }
    }

    /// Every leaf's scores for `ids`.
    pub(super) async fn score(
        &self,
        coordinator: &CoordinatorServiceImpl,
        ids: &[u64],
    ) -> Result<ChunkScores, Status> {
        let (legs, fused) = match self {
            Self::Dense(dense) => (vec![dense.score(coordinator, ids).await?], false),
            Self::Lexical(lexical) => (vec![lexical.score(coordinator, ids).await?], false),
            Self::Hybrid(dense, lexical) => (
                vec![
                    dense.score(coordinator, ids).await?,
                    lexical.score(coordinator, ids).await?,
                ],
                true,
            ),
        };
        Ok(ChunkScores { legs, fused })
    }
}

impl DenseLeg<'_> {
    async fn score(
        &self,
        coordinator: &CoordinatorServiceImpl,
        ids: &[u64],
    ) -> Result<(String, HashMap<u64, f32>), Status> {
        let scores = coordinator
            .dense_signal(self.vector, ids, self.field, self.model)
            .await?;
        Ok((self.id.to_string(), scores))
    }
}

impl LexicalLeg<'_> {
    async fn score(
        &self,
        coordinator: &CoordinatorServiceImpl,
        ids: &[u64],
    ) -> Result<(String, HashMap<u64, f32>), Status> {
        let scores = coordinator
            .selection_lexical_signal(&self.text, self.analysis.as_ref(), ids)
            .await?;
        Ok((self.id.to_string(), scores))
    }
}

fn dense_leg<'a>(
    run: &Run<'a>,
    id: &'a str,
    query: &'a DenseQuery,
) -> Result<DenseLeg<'a>, Status> {
    if run.dense.fp32_pool || query.precision == crate::pb::DensePrecisionRequest::Fp32 as i32 {
        return Err(refuse(
            "document mode scores the chunks outside the pool with the provider's native \
             scores, so it is not served on an FP32 dense selection; request native or \
             quantized precision",
        ));
    }
    Ok(DenseLeg {
        id,
        vector: &query.vector,
        field: &query.field,
        model: &query.embedding_model,
    })
}

fn lexical_leg<'a>(
    run: &Run<'a>,
    id: &'a str,
    query: &'a LexicalQuery,
) -> Result<LexicalLeg<'a>, Status> {
    if query.phrase.is_some()
        || !query.prefixes.is_empty()
        || !query.score_stages.is_empty()
        || !query.synonyms.is_empty()
    {
        return Err(refuse(
            "document mode is served on a plain lexical leaf: a phrase, term prefixes, \
             score stages or synonym rules change the score the chunks outside the pool \
             would need",
        ));
    }
    Ok(LexicalLeg {
        id,
        text: run.effective_text(query),
        analysis: query.analysis.clone(),
    })
}

impl ChunkScores {
    /// Whether the selection fused several leaves, so a chunk outside the
    /// pool has signals but no score comparable to the pool's.
    pub(super) fn fused(&self) -> bool {
        self.fused
    }

    /// Checks that every leaf scores pool chunk `hit` exactly as the
    /// selection did: its score for a single leaf, and each signal the
    /// selection reported for a fused one. A fused hit always reports the
    /// leaves that scored it, so one without a signal does not agree.
    pub(super) fn check_pool(&self, hit: &QueryHit) -> Result<(), Status> {
        let agrees = if self.fused {
            !hit.signals.is_empty()
                && hit.signals.iter().all(|signal| {
                    self.legs
                        .iter()
                        .find(|(id, _)| *id == signal.id)
                        .is_some_and(|(_, scores)| same(scores.get(&hit.doc_id), signal.score))
                })
        } else {
            same(self.legs[0].1.get(&hit.doc_id), hit.score)
        };
        if agrees {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "document mode: the chunk scorer gives chunk {} a different score than the \
             selection did; the chunks outside the pool cannot be scored comparably",
            hit.doc_id
        )))
    }

    /// A chunk's hit as expansion lists it outside the pool, and its
    /// score when it has one comparable to the pool's: the leaf's score
    /// for a single leaf, never for a fused selection. Each leaf that
    /// scored the chunk contributes a signal.
    pub(super) fn outside_hit(&self, doc_id: u64) -> (QueryHit, Option<f32>) {
        let signals: Vec<QuerySignal> = self
            .legs
            .iter()
            .filter_map(|(id, scores)| {
                scores.get(&doc_id).map(|&score| QuerySignal {
                    id: id.clone(),
                    score,
                })
            })
            .collect();
        let score = (!self.fused)
            .then(|| signals.first().map(|signal| signal.score))
            .flatten();
        let hit = QueryHit {
            doc_id,
            score: score.unwrap_or(0.0),
            matched: signals.iter().map(|signal| signal.id.clone()).collect(),
            signals,
            in_pool: false,
            ..Default::default()
        };
        (hit, score)
    }
}

fn same(rescored: Option<&f32>, selected: f32) -> bool {
    rescored.map(|score| score.to_bits()) == Some(selected.to_bits())
}

#[cfg(test)]
impl ChunkScores {
    /// Scores of one unfused leaf named `id`.
    pub(super) fn single(id: &str, scores: HashMap<u64, f32>) -> Self {
        Self {
            legs: vec![(id.to_string(), scores)],
            fused: false,
        }
    }

    /// Scores of a fused two-leaf selection.
    pub(super) fn hybrid(
        dense: (&str, HashMap<u64, f32>),
        lexical: (&str, HashMap<u64, f32>),
    ) -> Self {
        Self {
            legs: vec![
                (dense.0.to_string(), dense.1),
                (lexical.0.to_string(), lexical.1),
            ],
            fused: true,
        }
    }
}
