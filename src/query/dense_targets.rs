//! Every dense query in a request names the vector field it reads and the
//! embedding model its query vector came from. The coordinator checks that
//! the names are there before it pins read versions on any shard; each
//! shard then checks the model against the embedding its field keeps.

use tonic::Status;

use crate::pb::{
    search_query, selection_query, QueryRequest, SearchQuery, SelectionOperator, SelectionQuery,
};

/// The selection tree's dense leaves and the boosts' dense queries.
pub(crate) fn require_dense_targets(request: &QueryRequest) -> Result<(), Status> {
    if let Some(selection) = &request.selection {
        selection_targets(selection)?;
    }
    for boost in &request.boosts {
        if let Some(query) = &boost.query {
            search_target(query)?;
        }
    }
    Ok(())
}

fn is_dense(node: &Option<selection_query::Node>) -> bool {
    matches!(
        node,
        Some(selection_query::Node::Search(SearchQuery {
            query: Some(search_query::Query::Dense(_)),
            ..
        }))
    )
}

/// Whether all the request reads is one dense leaf, filtered or not: the
/// scan, the rescore of its pool and the identities of its page.
pub(crate) fn reads_one_dense_leaf(request: &QueryRequest) -> bool {
    let QueryRequest {
        selection,
        boosts,
        scorer,
        sort,
        projections,
        highlight,
        collapse,
        aggregate,
        document,
        // What names, bounds or describes the request reads nothing.
        request_id: _,
        k: _,
        selection_k: _,
        profile: _,
        cursor: _,
        required_topology_generation: _,
        collection: _,
        explain: _,
        allow_partial_results: _,
        shard_timeout_ms: _,
        query_timeout_ms: _,
        include_shard_stats: _,
    } = request;
    let reads_more = !boosts.is_empty()
        || scorer.is_some()
        || !sort.is_empty()
        || !projections.is_empty()
        || highlight.is_some()
        || collapse.is_some()
        || aggregate.is_some()
        || document.is_some();
    let Some(selection) = selection.as_ref().filter(|_| !reads_more) else {
        return false;
    };
    let Some(selection_query::Node::Composite(composite)) = &selection.node else {
        return is_dense(&selection.node);
    };
    let filter = |node: &Option<selection_query::Node>| {
        matches!(node, Some(selection_query::Node::Filter(_)))
    };
    let clauses = || composite.clauses.iter().map(|clause| &clause.node);
    composite.operator() == SelectionOperator::And
        && clauses().all(|node| filter(node) || is_dense(node))
        && clauses().filter(|node| is_dense(node)).count() == 1
}

/// Whether the request's plan needs to know the shards' vector backends: its
/// selection is a dense leaf, or a composite of one.
pub(crate) fn plans_a_dense_leaf(request: &QueryRequest) -> bool {
    let Some(selection) = &request.selection else {
        return false;
    };
    match &selection.node {
        Some(selection_query::Node::Composite(composite)) => composite
            .clauses
            .iter()
            .any(|clause| is_dense(&clause.node)),
        node => is_dense(node),
    }
}

fn selection_targets(selection: &SelectionQuery) -> Result<(), Status> {
    match &selection.node {
        Some(selection_query::Node::Search(search)) => search_target(search),
        Some(selection_query::Node::Composite(composite)) => {
            composite.clauses.iter().try_for_each(selection_targets)
        }
        Some(selection_query::Node::Boolean(boolean)) => boolean
            .must
            .iter()
            .chain(&boolean.should)
            .chain(&boolean.must_not)
            .try_for_each(selection_targets),
        Some(selection_query::Node::Filter(_)) | None => Ok(()),
    }
}

fn search_target(search: &SearchQuery) -> Result<(), Status> {
    let Some(search_query::Query::Dense(dense)) = &search.query else {
        return Ok(());
    };
    if dense.field.is_empty() {
        return Err(Status::invalid_argument(format!(
            "dense query {:?}: a vector read requires a field",
            search.id
        )));
    }
    if dense.embedding_model.is_empty() {
        return Err(Status::invalid_argument(format!(
            "dense query {:?}: a vector read requires an embedding_model",
            search.id
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::{BoostQuery, CompositeSearchStrategy, DenseQuery};

    fn dense(id: &str, field: &str, model: &str) -> SearchQuery {
        SearchQuery {
            id: id.into(),
            query: Some(search_query::Query::Dense(DenseQuery {
                field: field.into(),
                embedding_model: model.into(),
                vector: vec![1.0],
                ..Default::default()
            })),
        }
    }

    fn leaf(search: SearchQuery) -> SelectionQuery {
        SelectionQuery {
            node: Some(selection_query::Node::Search(search)),
        }
    }

    fn refusal(request: &QueryRequest) -> String {
        let status = require_dense_targets(request).unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        status.message().to_string()
    }

    #[test]
    fn a_named_leaf_passes() {
        let request = QueryRequest {
            selection: Some(leaf(dense("v", "vector", "m"))),
            ..Default::default()
        };
        require_dense_targets(&request).unwrap();
    }

    #[test]
    fn a_leaf_without_a_field_is_refused() {
        let request = QueryRequest {
            selection: Some(leaf(dense("nofield", "", "m"))),
            ..Default::default()
        };
        let message = refusal(&request);
        assert!(message.contains("\"nofield\"") && message.contains("requires a field"));
    }

    #[test]
    fn a_composite_clause_without_a_model_is_refused() {
        let composite = CompositeSearchStrategy {
            clauses: vec![
                leaf(dense("named", "vector", "m")),
                leaf(dense("unnamed", "vector", "")),
            ],
            ..Default::default()
        };
        let request = QueryRequest {
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Composite(composite)),
            }),
            ..Default::default()
        };
        let message = refusal(&request);
        assert!(message.contains("\"unnamed\"") && message.contains("embedding_model"));
    }

    #[test]
    fn a_boost_without_a_model_is_refused() {
        let request = QueryRequest {
            selection: Some(leaf(dense("v", "vector", "m"))),
            boosts: vec![BoostQuery {
                query: Some(dense("boost", "vector", "")),
                ..Default::default()
            }],
            ..Default::default()
        };
        let message = refusal(&request);
        assert!(message.contains("\"boost\"") && message.contains("embedding_model"));
    }
}
