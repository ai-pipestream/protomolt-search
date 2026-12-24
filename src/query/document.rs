//! Document mode: a parent collapse whose groups are whole documents.
//! Discovery is the ordinary collapse over the selection's pool; each
//! returned document is then expanded to every admitted chunk across the
//! shards, and the chunks outside the pool are scored by the leaf's own
//! candidate scorer.

use std::collections::HashMap;

use tonic::Status;

use super::refuse;
use super::run::Run;
use super::selection::Shape;
use crate::coordinator::{CoordinatorServiceImpl, ExpandedPage, RequestFilters};
use crate::pb::{
    AnalysisSpec, DocumentChunkOrder, DocumentMode, QueryGroup, QueryHit, QueryRequest, QuerySignal,
};

/// How a chunk outside the pool is scored: the selection leaf's own
/// candidate seam, which emits the same scores a full search does.
pub(super) enum ChunkScorer<'a> {
    Dense {
        id: &'a str,
        vector: &'a [f32],
        field: &'a str,
        model: &'a str,
    },
    Lexical {
        id: &'a str,
        text: String,
        analysis: Option<AnalysisSpec>,
    },
}

impl ChunkScorer<'_> {
    fn id(&self) -> &str {
        match self {
            ChunkScorer::Dense { id, .. } | ChunkScorer::Lexical { id, .. } => id,
        }
    }

    async fn score(
        &self,
        coordinator: &CoordinatorServiceImpl,
        ids: &[u64],
    ) -> Result<HashMap<u64, f32>, Status> {
        match self {
            ChunkScorer::Dense {
                vector,
                field,
                model,
                ..
            } => coordinator.dense_signal(vector, ids, field, model).await,
            ChunkScorer::Lexical { text, analysis, .. } => {
                coordinator
                    .selection_lexical_signal(text, analysis.as_ref(), ids)
                    .await
            }
        }
    }
}

/// A validated document-mode request.
pub(super) struct DocumentPlan<'a> {
    max_chunks: u32,
    order: DocumentChunkOrder,
    /// The membership filters the selection applied to every row.
    filters: RequestFilters,
    scorer: ChunkScorer<'a>,
}

/// The document mode of `req`, validated, or `None` without one.
pub(super) fn plan<'a>(run: &Run<'a>) -> Result<Option<DocumentPlan<'a>>, Status> {
    let req = run.base.req;
    let selection: &'a super::selection::Plan<'a> = run.base.plan;
    let Some(spec) = req.document.as_ref() else {
        return Ok(None);
    };
    check_collapse_shape(req)?;
    let order = check_spec(spec, run.base.coordinator.max_k())?;
    check_companions(req, run)?;
    let scorer = match &selection.shape {
        Shape::Dense { id, query } => {
            if run.dense.fp32_pool
                || query.precision == crate::pb::DensePrecisionRequest::Fp32 as i32
            {
                return Err(refuse(
                    "document mode scores the chunks outside the pool with the provider's \
                     native scores, so it is not served on an FP32 dense selection; request \
                     native or quantized precision",
                ));
            }
            ChunkScorer::Dense {
                id,
                vector: &query.vector,
                field: &query.field,
                model: &query.embedding_model,
            }
        }
        Shape::Lexical { id, query } => {
            if query.phrase.is_some()
                || !query.prefixes.is_empty()
                || !query.score_stages.is_empty()
                || !query.synonyms.is_empty()
            {
                return Err(refuse(
                    "document mode is served on a plain lexical leaf: a phrase, term \
                     prefixes, score stages or synonym rules change the score the chunks \
                     outside the pool would need",
                ));
            }
            ChunkScorer::Lexical {
                id,
                text: run.effective_text(query),
                analysis: query.analysis.clone(),
            }
        }
        Shape::Composite { .. } => {
            return Err(refuse(
                "document mode is served on a single dense or lexical leaf; a hybrid \
                 selection is refused until its chunks outside the pool can be scored",
            ))
        }
        Shape::Browse => unreachable!("a collapse refuses a browse first"),
    };
    Ok(Some(DocumentPlan {
        max_chunks: spec.max_chunks_per_document,
        order,
        filters: RequestFilters::compile(&selection.geo_filters, &run.filter)?,
        scorer,
    }))
}

fn check_collapse_shape(req: &QueryRequest) -> Result<(), Status> {
    let Some(collapse) = req.collapse.as_ref() else {
        return Err(refuse(
            "document mode rides a parent collapse: set collapse.column to \"parent_id\"",
        ));
    };
    if collapse.column != "parent_id" || collapse.map_key.is_some() {
        return Err(refuse(
            "document mode collapses by parent_id: set collapse.column to \"parent_id\" \
             with no map_key",
        ));
    }
    if collapse.inner_hits != 0 {
        return Err(refuse(
            "document mode lists every chunk of each document; leave collapse.inner_hits \
             at 0",
        ));
    }
    Ok(())
}

fn check_spec(spec: &DocumentMode, max_k: u32) -> Result<DocumentChunkOrder, Status> {
    if spec.max_chunks_per_document == 0 {
        return Err(refuse(
            "document mode: max_chunks_per_document is required and must be nonzero",
        ));
    }
    if spec.max_chunks_per_document > max_k {
        return Err(refuse(format!(
            "document mode: max_chunks_per_document {} is above the coordinator's max_k \
             ({max_k})",
            spec.max_chunks_per_document
        )));
    }
    match DocumentChunkOrder::try_from(spec.chunk_order) {
        Ok(order @ (DocumentChunkOrder::Score | DocumentChunkOrder::Position)) => Ok(order),
        _ => Err(refuse(
            "document mode: chunk_order is required (DOCUMENT_CHUNK_ORDER_SCORE or \
             DOCUMENT_CHUNK_ORDER_POSITION)",
        )),
    }
}

/// Request parts whose output a chunk outside the pool cannot carry.
fn check_companions(req: &QueryRequest, run: &Run<'_>) -> Result<(), Status> {
    let named = if !req.boosts.is_empty() {
        Some("a boost")
    } else if run.scorer.is_some() {
        Some("the composite scorer")
    } else if req.explain {
        Some("explain")
    } else if req.highlight.is_some() {
        Some("highlighting")
    } else if req.aggregate.is_some() {
        Some("a pool aggregation")
    } else {
        None
    };
    match named {
        Some(part) => Err(refuse(format!(
            "document mode does not combine with {part}: the chunks it adds from outside \
             the pool carry only the leaf's own score"
        ))),
        None => Ok(()),
    }
}

/// The parent of a document-mode group, from its collapse key.
fn group_parent(group: &QueryGroup) -> Result<u64, Status> {
    match group.key.as_ref().and_then(|key| key.value.as_ref()) {
        Some(crate::pb::sort_value::Value::UnsignedInteger(parent)) => Ok(*parent),
        _ => Err(Status::internal(
            "a parent_id collapse group carries no unsigned parent key",
        )),
    }
}

/// Expands every group to its whole document and orders its chunks.
/// `hits` are the page's representatives, one per group in group order.
pub(super) async fn expand_groups(
    coordinator: &CoordinatorServiceImpl,
    plan: &DocumentPlan<'_>,
    hits: &mut Vec<QueryHit>,
    groups: &mut Vec<QueryGroup>,
) -> Result<(), Status> {
    let mut parents = groups
        .iter()
        .map(group_parent)
        .collect::<Result<Vec<u64>, Status>>()?;
    let page = coordinator
        .expand_parents(&parents, &plan.filters, plan.max_chunks)
        .await?;
    if !page.whole {
        leave_out_lost_rows(&page, hits, groups, &mut parents)?;
    }
    let total: u64 = parents
        .iter()
        .map(|parent| page.documents[parent].chunks.len() as u64)
        .sum();
    if total > u64::from(coordinator.max_k()) {
        return Err(Status::failed_precondition(format!(
            "document mode: the {} documents of this page hold {total} chunks, above the \
             coordinator's max_k ({}); lower k or max_chunks_per_document",
            groups.len(),
            coordinator.max_k()
        )));
    }
    let ids: Vec<u64> = parents
        .iter()
        .flat_map(|parent| page.documents[parent].chunks.iter().map(|&(id, _)| id))
        .collect();
    let scores = plan.scorer.score(coordinator, &ids).await?;
    for (group, parent) in groups.iter_mut().zip(&parents) {
        let expanded = super::document_group::Expanded {
            chunks: &page.documents[parent].chunks,
            whole: page.whole,
        };
        super::document_group::complete(
            group,
            *parent,
            expanded,
            &scores,
            plan.order,
            plan.scorer.id(),
        )?;
    }
    Ok(())
}

/// A shard the request went on without leaves the answer with its rows,
/// as a shard lost during selection does: a document whose representative
/// it held leaves the page (its rank came from a row that can no longer be
/// read), and its rows leave every other document's pool chunks. The rest
/// are listed from the shards that answered and reported incomplete.
fn leave_out_lost_rows(
    page: &ExpandedPage,
    hits: &mut Vec<QueryHit>,
    groups: &mut Vec<QueryGroup>,
    parents: &mut Vec<u64>,
) -> Result<(), Status> {
    let aligned = hits.len() == groups.len()
        && hits
            .iter()
            .zip(groups.iter())
            .all(|(hit, group)| group.hits.first().map(|h| h.doc_id) == Some(hit.doc_id));
    if !aligned {
        return Err(Status::internal(
            "document mode: the page's representatives do not match its groups",
        ));
    }
    let keep: Vec<bool> = hits.iter().map(|hit| page.answered(hit.doc_id)).collect();
    let mut kept = keep.iter().copied();
    hits.retain(|_| kept.next().unwrap_or(false));
    let mut kept = keep.iter().copied();
    groups.retain(|_| kept.next().unwrap_or(false));
    let mut kept = keep.iter().copied();
    parents.retain(|_| kept.next().unwrap_or(false));
    for (rank, hit) in hits.iter_mut().enumerate() {
        hit.rank = rank as u32 + 1;
    }
    for group in groups.iter_mut() {
        group.hits.retain(|hit| page.answered(hit.doc_id));
    }
    Ok(())
}

/// A chunk's hit as expansion lists it outside the pool.
pub(super) fn expanded_hit(doc_id: u64, score: Option<f32>, leaf: &str) -> QueryHit {
    QueryHit {
        doc_id,
        score: score.unwrap_or(0.0),
        signals: score
            .map(|score| QuerySignal {
                id: leaf.to_string(),
                score,
            })
            .into_iter()
            .collect(),
        matched: score.map(|_| leaf.to_string()).into_iter().collect(),
        in_pool: false,
        ..Default::default()
    }
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
