//! Which requests read everything at the versions pinned before them.

use crate::pb::{search_query, selection_query, QueryRequest, SearchQuery, SelectionQuery};

/// Whether every call the request makes can read the rows of the version it
/// names, whatever is written meanwhile. Its answer is then of one state
/// without a second look at the shards' versions. A request that a call
/// cannot follow so is looked at again, and refused when a shard moved.
///
/// The call that keeps a shape out: a term prefix reads the dictionary as it
/// stands, and a Boolean root, a collapse and document mode resolve their
/// rows under the shard's current version.
pub(crate) fn reads_at_one_version(request: &QueryRequest) -> bool {
    let QueryRequest {
        selection,
        boosts,
        collapse,
        document,
        // Read at a named version: values, aggregates, snippets and the
        // rows of a column order.
        scorer: _,
        sort: _,
        projections: _,
        highlight: _,
        aggregate: _,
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
    collapse.is_none()
        && document.is_none()
        && selection.as_ref().is_some_and(selection_reads)
        && boosts
            .iter()
            .all(|boost| boost.query.as_ref().is_some_and(search_reads))
}

fn selection_reads(selection: &SelectionQuery) -> bool {
    match &selection.node {
        Some(selection_query::Node::Search(search)) => search_reads(search),
        Some(selection_query::Node::Filter(_)) => true,
        Some(selection_query::Node::Composite(composite)) => {
            composite.clauses.iter().all(selection_reads)
        }
        Some(selection_query::Node::Boolean(_)) | None => false,
    }
}

fn search_reads(search: &SearchQuery) -> bool {
    match &search.query {
        Some(search_query::Query::Dense(_)) => true,
        Some(search_query::Query::Lexical(lexical)) => lexical.prefixes.is_empty(),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::{
        AggregateRequest, BooleanQuery, BoostQuery, CollapseSpec, CompositeSearchStrategy,
        DenseQuery, DocumentMode, FilterQuery, LexicalQuery, TermPrefix,
    };

    fn dense() -> SearchQuery {
        SearchQuery {
            id: "v".into(),
            query: Some(search_query::Query::Dense(DenseQuery::default())),
        }
    }

    fn text(prefixes: Vec<TermPrefix>) -> SearchQuery {
        SearchQuery {
            id: "t".into(),
            query: Some(search_query::Query::Lexical(LexicalQuery {
                text: "word".into(),
                prefixes,
                ..Default::default()
            })),
        }
    }

    fn node(node: selection_query::Node) -> SelectionQuery {
        SelectionQuery { node: Some(node) }
    }

    fn all_of(clauses: Vec<SelectionQuery>) -> SelectionQuery {
        node(selection_query::Node::Composite(CompositeSearchStrategy {
            clauses,
            ..Default::default()
        }))
    }

    fn of(selection: SelectionQuery) -> QueryRequest {
        QueryRequest {
            selection: Some(selection),
            ..Default::default()
        }
    }

    #[test]
    fn text_vectors_and_filters_with_facets_order_and_boosts_are() {
        let filter = || node(selection_query::Node::Filter(FilterQuery::default()));
        let search = |query| node(selection_query::Node::Search(query));
        for selection in [
            search(text(Vec::new())),
            search(dense()),
            filter(),
            all_of(vec![
                filter(),
                all_of(vec![search(dense()), search(text(Vec::new()))]),
            ]),
        ] {
            let request = QueryRequest {
                aggregate: Some(AggregateRequest::default()),
                sort: vec![Default::default()],
                boosts: vec![BoostQuery {
                    query: Some(text(Vec::new())),
                    ..Default::default()
                }],
                ..of(selection)
            };
            assert!(reads_at_one_version(&request), "{request:?}");
        }
    }

    #[test]
    fn what_a_call_reads_as_it_stands_is_not() {
        let prefix = || text(vec![TermPrefix::default()]);
        let leaf = || node(selection_query::Node::Search(text(Vec::new())));
        let boosted = QueryRequest {
            boosts: vec![BoostQuery {
                query: Some(prefix()),
                ..Default::default()
            }],
            ..of(leaf())
        };
        let collapsed = QueryRequest {
            collapse: Some(CollapseSpec::default()),
            ..of(leaf())
        };
        let whole_documents = QueryRequest {
            document: Some(DocumentMode::default()),
            ..of(leaf())
        };
        for request in [
            QueryRequest::default(),
            of(node(selection_query::Node::Search(prefix()))),
            of(all_of(vec![
                leaf(),
                node(selection_query::Node::Search(prefix())),
            ])),
            of(node(
                selection_query::Node::Boolean(BooleanQuery::default()),
            )),
            boosted,
            collapsed,
            whole_documents,
        ] {
            assert!(!reads_at_one_version(&request), "{request:?}");
        }
    }
}
