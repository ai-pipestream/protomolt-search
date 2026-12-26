//! Request preparation: every rule that can refuse a non-boolean
//! request is checked here, in a fixed order, before a shard is asked.

use tonic::Status;

use super::boosts::parse_boosts;
use super::ids::{check_ids, signal_ids};
use super::prepare_dense::{fp32_pool, resolve_dense, resolve_quality};
use super::prepare_depth::{plan_depths, selection_depth, PoolUse};
use super::refuse;
use super::run::{Base, Run};
use super::selection::{Plan, Shape};
use crate::coordinator::{CompiledAggregate, CoordinatorServiceImpl};
use crate::pb::{CompositeScorer, LexicalQuery, QueryRequest};
use crate::turbo_bridge::query_plan::BoundOnePassQuery;

/// Validate the request against its selection and fix everything the
/// route runs under. The order of the checks is the order a request
/// with several faults is refused in.
pub(super) async fn prepare<'a>(
    base: Base<'a>,
    pool_aggregate: Option<CompiledAggregate>,
) -> Result<Run<'a>, Status> {
    let Base {
        coordinator,
        req,
        plan,
        ..
    } = base;
    let mut prof: Option<crate::pb::QueryProfile> = req.profile.then(Default::default);
    let highlight = prepare_highlight(coordinator, req, &plan.shape)?;
    let (filter, one_pass) = bind_filter(&base)?;
    if let Some(p) = prof.as_mut() {
        // The route reports the shards its own fan-out skipped; the
        // knob may change before it reads the mask.
        p.shards_total = coordinator.shards_total();
    }
    let mut dense = resolve_dense(&base, &filter).await?;
    dense.fp32_pool = fp32_pool(&plan.shape, &dense)?;
    check_ids(plan, &req.boosts)?;
    let scorer = validate_scorer(req, plan)?;
    let projections = compile_projections(req, &plan.shape)?;
    check_sort(req, &plan.shape, scorer.is_some())?;
    check_collapse(req, &plan.shape)?;
    resolve_quality(&base, &mut dense).await?;
    let selection_k = selection_depth(req, &dense)?;
    let boosts = parse_boosts(&req.boosts, &plan.shape, scorer.is_some())?;
    check_explain(req, &plan.shape)?;
    let uses = PoolUse {
        scorer: scorer.is_some(),
        aggregate: pool_aggregate.is_some(),
    };
    let (cursor, depths) = plan_depths(&base, &mut dense, selection_k, uses)?;
    let mut run = Run {
        base,
        prof,
        filter,
        one_pass,
        dense,
        highlight,
        scorer,
        boosts,
        projections,
        pool_aggregate,
        cursor,
        depths,
        document: None,
    };
    run.document = super::document::plan(&run)?;
    Ok(run)
}

/// The selection's CEL filters as one predicate. When the coordinator
/// runs the one-pass query analyzer, the query text is analyzed and
/// bound here, and the structured filter it synthesized is ANDed on.
fn bind_filter(
    Base {
        coordinator,
        plan,
        moment,
        ..
    }: &Base<'_>,
) -> Result<(String, Option<BoundOnePassQuery>), Status> {
    let filter = all_of(&plan.cel, None);
    let Some(reader) = coordinator.one_pass_query() else {
        return Ok((filter, None));
    };
    let raw_q = match &plan.shape {
        Shape::Lexical { query, .. } | Shape::Composite { lexical: query, .. } => {
            Some(query.text.as_str())
        }
        Shape::Dense { query, .. } => Some(query.query_text.as_str()),
        Shape::Browse => None,
    };
    let Some(q_text) = raw_q.filter(|s| !s.trim().is_empty()) else {
        return Ok((filter, None));
    };
    let moment = moment.ok_or_else(|| Status::internal("no moment to read the query's text at"))?;
    let q_plan = reader.read(q_text, moment)?;
    let bound = crate::turbo_bridge::query_plan::bind_one_pass_query(
        &q_plan,
        &reader.columns,
        (!filter.is_empty()).then_some(filter.as_str()),
    )?;
    if bound.synthesized_cel.is_empty() {
        return Ok((filter, Some(bound)));
    }
    let filter = all_of(&plan.cel, Some(&bound.synthesized_cel));
    Ok((filter, Some(bound)))
}

/// One expression that holds when every filter leaf and the analyzer's
/// synthesized clause, if there is one, does. A part with nothing to
/// join passes through as written, so it meets the CEL front-end's
/// ceilings exactly as its caller wrote it. Joined parts each take one
/// bracket, which is one of their [`crate::cel::MAX_NESTING`] levels,
/// and count together against [`crate::cel::MAX_SOURCE_BYTES`].
fn all_of(leaves: &[&str], clause: Option<&str>) -> String {
    let parts: Vec<&str> = leaves.iter().copied().chain(clause).collect();
    match parts.as_slice() {
        [part] => (*part).to_string(),
        parts => parts
            .iter()
            .map(|part| format!("({part})"))
            .collect::<Vec<_>>()
            .join(" && "),
    }
}

/// Validate `QueryRequest.highlight` across every shape that accepts it,
/// refusing unscored or textless routes and mismatched Stage-2 fields
/// before any shard is queried.
fn prepare_highlight(
    coordinator: &CoordinatorServiceImpl,
    req: &QueryRequest,
    shape: &Shape<'_>,
) -> Result<Option<crate::highlight::Plan>, Status> {
    let Some(spec) = req.highlight.as_ref() else {
        return Ok(None);
    };
    match shape {
        Shape::Browse => {
            return Err(refuse(
                "highlight requires a scored selection: a browse computes no relevance and \
                 cuts no snippets",
            ));
        }
        Shape::Dense { query, .. } if query.query_text.trim().is_empty() => {
            return Err(refuse(
                "highlight on a dense selection is cut by the Stage-2 text reranker, \
                 which reads DenseQuery.query_text; this request carries only the vector",
            ));
        }
        Shape::Composite { lexical, .. } if lexical.text.trim().is_empty() => {
            return Err(refuse(
                "highlight on a composite selection is cut by the Stage-2 text reranker, \
                 which reads the lexical query text",
            ));
        }
        Shape::Lexical { .. } | Shape::Dense { .. } | Shape::Composite { .. } => {}
    }
    let plan = crate::highlight::Plan::from_spec(spec)?;
    if matches!(shape, Shape::Dense { .. } | Shape::Composite { .. }) {
        let rerank_field = coordinator
            .rerank_spec()
            .map_or("body", |r| r.field.as_str());
        for field in &plan.fields {
            if field != rerank_field {
                return Err(refuse(format!(
                    "HighlightSpec.fields: Stage-2 reranking highlights field {rerank_field:?}, \
                     not {field:?}"
                )));
            }
        }
    }
    Ok(Some(plan))
}

/// The request's composite scorer, when it names one. An empty scorer
/// message is treated as absent (a set-but-empty one names neither
/// operation nor dimensions).
pub(super) fn named_scorer(req: &QueryRequest) -> Option<&CompositeScorer> {
    req.scorer
        .as_ref()
        .filter(|s| s.operation != 0 || !s.dimensions.is_empty())
}

fn validate_scorer(
    req: &QueryRequest,
    plan: &Plan<'_>,
) -> Result<Option<crate::ltr::Scorer>, Status> {
    let Some(scorer) = named_scorer(req) else {
        return Ok(None);
    };
    if matches!(plan.shape, Shape::Browse) {
        return Err(refuse(
            "the composite scorer requires a SCORED selection: a browse has no \
             relevance signals to combine, and its deterministic id (or column) \
             order is the whole contract of the route",
        ));
    }
    Ok(Some(crate::ltr::Scorer::validate(
        scorer,
        &signal_ids(plan, &req.boosts),
    )?))
}

/// Projections: the lexical route carries them natively (bitwise the
/// path that always served them); a sorted lexical leaf and every other
/// shape — browse included — fetches them post-selection by id through
/// the FetchValues seam. The selection is already fixed when that runs,
/// so no pruning certificate is involved.
fn compile_projections(
    req: &QueryRequest,
    shape: &Shape<'_>,
) -> Result<Vec<crate::pb::CompiledProjection>, Status> {
    if req.projections.is_empty() || (req.sort.is_empty() && matches!(shape, Shape::Lexical { .. }))
    {
        return Ok(Vec::new());
    }
    crate::coordinator::compile_projections(&req.projections)
}

/// A column sort is served on a browse or a single lexical leaf that
/// carries no relevance shape, and never together with a collapse.
fn check_sort(req: &QueryRequest, shape: &Shape<'_>, scorer_present: bool) -> Result<(), Status> {
    if req.sort.is_empty() {
        return Ok(());
    }
    for sort in &req.sort {
        crate::sortkeys::target_field(&sort.column)?;
    }
    match shape {
        Shape::Browse => {}
        Shape::Lexical { query, .. } => {
            if let Some(what) = sorted_leaf_relevance(req, query, scorer_present) {
                return Err(refuse(format!(
                    "sort over a lexical leaf orders the leaf's exact term membership \
                     (the BM25 positive-score set) by the columns and computes no \
                     relevance; {what} on the request would be a silent no-op"
                )));
            }
        }
        Shape::Dense { .. } | Shape::Composite { .. } => {
            return Err(refuse(
                "sort by column is served on a browse or a single lexical leaf: a \
                 dense or composite selection has no membership to order (every \
                 document is a candidate), so a column order over it would be a \
                 relevance cut in disguise; name the cut as a filter, or collapse",
            ));
        }
    }
    if req.collapse.is_some() {
        return Err(refuse(
            "collapse and sort do not combine: collapse picks each group's \
             representative by relevance, and a sorted query computes none",
        ));
    }
    Ok(())
}

/// The first relevance shape a sorted lexical request names. A column
/// order over a lexical leaf walks the leaf's exact term membership
/// without scoring; every relevance shape on the leaf or the request
/// would be silently dropped.
fn sorted_leaf_relevance(
    req: &QueryRequest,
    query: &LexicalQuery,
    scorer_present: bool,
) -> Option<&'static str> {
    if query.phrase.is_some() {
        Some("a phrase")
    } else if !query.prefixes.is_empty() {
        Some("term prefixes")
    } else if !query.score_stages.is_empty() {
        Some("score stages")
    } else if !req.boosts.is_empty() {
        Some("a boost")
    } else if scorer_present {
        Some("the composite scorer")
    } else if req.highlight.is_some() {
        Some("highlighting")
    } else if !query.synonyms.is_empty() {
        Some("synonym rules")
    } else {
        None
    }
}

fn check_collapse(req: &QueryRequest, shape: &Shape<'_>) -> Result<(), Status> {
    let Some(collapse) = &req.collapse else {
        return Ok(());
    };
    crate::sortkeys::target_field(&collapse.column)?;
    if matches!(shape, Shape::Browse) {
        return Err(refuse(
            "collapse needs a SCORED selection: a browse has no order to pick a \
             group's representative by",
        ));
    }
    Ok(())
}

/// The tree explains a score; a shape that computes none has no tree
/// to give and says so.
fn check_explain(req: &QueryRequest, shape: &Shape<'_>) -> Result<(), Status> {
    if !req.explain {
        return Ok(());
    }
    if matches!(shape, Shape::Browse) {
        return Err(refuse(
            "explain needs a SCORED selection: a browse computes no relevance, and its                  id (or column) order is the whole contract of the route",
        ));
    }
    if !req.sort.is_empty() {
        return Err(refuse(
            "explain is served on relevance-ordered results: a column sort over a                  lexical leaf walks its exact membership and computes no score to explain",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::all_of;
    use crate::cel::{compile_filter, MAX_NESTING};

    #[test]
    fn a_lone_part_passes_through_and_joined_parts_take_one_bracket_each() {
        assert_eq!(all_of(&[], None), "");
        assert_eq!(all_of(&["a || b"], None), "a || b");
        assert_eq!(all_of(&[], Some("s && t")), "s && t");
        assert_eq!(all_of(&["a", "b"], None), "(a) && (b)");
        assert_eq!(all_of(&["a || b"], Some("s && t")), "(a || b) && (s && t)");
        assert_eq!(all_of(&["a", "b"], Some("s")), "(a) && (b) && (s)");
    }

    /// The one bracket is all a joined part pays: a leaf one level under
    /// the nesting ceiling still compiles beside another and a clause.
    #[test]
    fn a_joined_part_one_level_under_the_ceiling_compiles() {
        let under = MAX_NESTING - 1;
        let leaf = format!("{}year >= 2{}", "(".repeat(under), ")".repeat(under));
        let joined = all_of(&[&leaf, &leaf], Some("year < 9 && year != 4"));
        compile_filter(&joined).unwrap();
        let at = format!("({leaf})");
        let refusal = compile_filter(&all_of(&[&at, &leaf], None)).unwrap_err();
        assert!(refusal.message().contains("nests deeper than"));
    }
}
