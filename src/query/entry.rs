//! The adapter's entry point: the request-level rules, then the route
//! the selection's shape maps onto.

use tonic::Status;

use super::boolean_execute::execute_recursive_boolean;
use super::browse::{execute_filter_browse, execute_sorted_lexical};
use super::composite::{execute_composite, Legs};
use super::dense::execute_dense;
use super::lexical::execute_lexical;
use super::pool::Routed;
use super::prepare::prepare;
use super::refuse;
use super::run::{Base, Deeper, Run};
use super::selection::{parse_selection, Shape};
use crate::coordinator::{CompiledAggregate, CoordinatorServiceImpl};
use crate::pb::{
    search_query, selection_query, AggregateRequest, QueryRequest, QueryResponse, SearchQuery,
    SelectionOperator, SelectionQuery,
};
use crate::turbo_bridge::query_reader::QueryMoment;

/// Execute one public query. Where its text is read for filters, it is read as
/// asked at `moment`.
///
/// A single-leaf collapse that finds too few groups asks for a deeper
/// pool, a page that rows before its cursor left short asks to be searched
/// that much deeper, and a route that lost a shard whose rows it had
/// already selected asks to run without it. The request is then run again
/// from here, so each run's futures are dropped before the next begins. A
/// lost shard is not asked again, so losses run a request again at most
/// once per shard; a page is searched deeper at most
/// [`super::run::DEEPER_RUNS`] times.
pub(crate) async fn execute(
    coordinator: &CoordinatorServiceImpl,
    mut req: QueryRequest,
    moment: Option<QueryMoment>,
) -> Result<QueryResponse, Status> {
    let mut deepened_to: Option<u32> = None;
    let mut deeper = Deeper::default();
    loop {
        let depth = match execute_once(coordinator, &req, moment, deeper).await? {
            Routed::Done(response) => return Ok(*response),
            Routed::Deepen(depth) => depth,
            Routed::Deeper(boundary) => {
                deeper = deeper.run_from(boundary)?;
                coordinator.forget_dropped_run();
                continue;
            }
            Routed::Again => {
                coordinator.forget_dropped_run();
                continue;
            }
        };
        if deepened_to.is_some_and(|last| depth <= last) {
            return Err(Status::internal(format!(
                "collapse asked to deepen its pool to {depth}, which is not past the {} it \
                 was just run at",
                req.selection_k
            )));
        }
        deepened_to = Some(depth);
        req.selection_k = depth;
        coordinator.forget_dropped_run();
    }
}

async fn execute_once(
    coordinator: &CoordinatorServiceImpl,
    req: &QueryRequest,
    moment: Option<QueryMoment>,
    deeper: Deeper,
) -> Result<Routed, Status> {
    let t_total = std::time::Instant::now();
    let selection = req
        .selection
        .as_ref()
        .ok_or_else(|| refuse("a query needs a selection tree"))?;
    let pool_aggregate = compile_pool_aggregate(req, selection)?;
    check_highlight(coordinator, req, selection)?;
    if let Some(selection_query::Node::Boolean(boolean)) = selection.node.as_ref() {
        return execute_recursive_boolean(coordinator, req, boolean)
            .await
            .map(|response| Routed::Done(Box::new(response)));
    }
    let plan = parse_selection(selection)?;
    let scoped = match plan.dense_query() {
        Some(query) => Some(coordinator.for_vector_field(&query.field, &query.embedding_model)?),
        None => None,
    };
    let base = Base {
        coordinator: scoped.as_ref().unwrap_or(coordinator),
        req,
        plan: &plan,
        moment,
        t_total,
        deeper,
    };
    let run = prepare(base, pool_aggregate).await?;
    dispatch(run).await
}

/// Whether an aggregation names a filter of its own. An aggregation
/// riding a query folds over the query's match set or pool instead.
pub(super) fn names_own_filter(aggregate: &AggregateRequest) -> bool {
    !aggregate.filter.trim().is_empty() || !aggregate.geo_filters.is_empty()
}

/// A pool aggregation compiles before selection, so a bad spec refuses
/// before searching shards; the public handler may already have probed
/// read versions. The fold itself runs once the pool is fixed.
fn compile_pool_aggregate(
    req: &QueryRequest,
    selection: &SelectionQuery,
) -> Result<Option<CompiledAggregate>, Status> {
    let Some(aggregate) = req.aggregate.as_ref() else {
        return Ok(None);
    };
    if matches!(selection.node, Some(selection_query::Node::Boolean(_))) {
        return Err(refuse(
            "a boolean root aggregates over its exact match set on \
             BooleanQuery.aggregate; QueryRequest.aggregate serves the pooled \
             shapes (a leaf, a composite, a scorer or boost pool) and a browse",
        ));
    }
    if names_own_filter(aggregate) {
        return Err(refuse(
            "QueryRequest.aggregate folds over the selection's candidate pool; its \
             own filter and geo_filters must be empty",
        ));
    }
    crate::coordinator::compile_aggregations(aggregate).map(Some)
}

/// Snippets are cut around the lexical leg's occurrence spans, which
/// only the single lexical selection carries to the client; every
/// other shape — the boolean planner included — refuses rather than
/// returning hits without them. A configured reranker cuts its own.
fn check_highlight(
    coordinator: &CoordinatorServiceImpl,
    req: &QueryRequest,
    selection: &SelectionQuery,
) -> Result<(), Status> {
    let single_lexical = is_single_lexical_selection(selection);
    let is_boolean = matches!(
        selection.node.as_ref(),
        Some(selection_query::Node::Boolean(_))
    );
    let rerank_enabled = coordinator
        .rerank_spec()
        .is_some_and(|spec| spec.shortlist_size > 0);
    if req.highlight.is_some() && (is_boolean || (!single_lexical && !rerank_enabled)) {
        return Err(refuse(
            "highlight is served for the single lexical selection only: no other shape \
             carries the occurrence spans snippets are cut around",
        ));
    }
    Ok(())
}

fn is_single_lexical_selection(selection: &SelectionQuery) -> bool {
    match selection.node.as_ref() {
        Some(selection_query::Node::Search(leaf)) => is_lexical_leaf(leaf),
        Some(selection_query::Node::Composite(composite))
            if composite.operator() == SelectionOperator::And && composite.scoring.is_none() =>
        {
            let mut lexical_leaves = 0usize;
            for clause in &composite.clauses {
                match clause.node.as_ref() {
                    Some(selection_query::Node::Filter(_)) => {}
                    Some(selection_query::Node::Search(leaf)) if is_lexical_leaf(leaf) => {
                        lexical_leaves += 1;
                    }
                    _ => return false,
                }
            }
            lexical_leaves == 1
        }
        _ => false,
    }
}

fn is_lexical_leaf(leaf: &SearchQuery) -> bool {
    matches!(leaf.query, Some(search_query::Query::Lexical(_)))
}

async fn dispatch(run: Run<'_>) -> Result<Routed, Status> {
    let base = run.base;
    match &base.plan.shape {
        Shape::Browse => execute_filter_browse(run)
            .await
            .map(|response| Routed::Done(Box::new(response))),
        Shape::Lexical { id, query } if !base.req.sort.is_empty() => {
            execute_sorted_lexical(run, id, query)
                .await
                .map(|response| Routed::Done(Box::new(response)))
        }
        Shape::Lexical { id, query } => execute_lexical(run, id, query).await,
        Shape::Dense { id, query } => execute_dense(run, id, query).await,
        Shape::Composite {
            dense_id,
            dense,
            lexical_id,
            lexical,
            strategy,
        } => {
            let legs = Legs {
                dense_id,
                dense,
                lexical_id,
                lexical,
                strategy,
            };
            execute_composite(run, legs).await
        }
    }
}
