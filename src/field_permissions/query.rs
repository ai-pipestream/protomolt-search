//! Query-wide field admission and automatic-detail disclosure. This runs
//! before shard reads; per-route checks remain at the internal boundaries.
use super::FieldScope;
use crate::pb::*;
use std::collections::BTreeSet;
use tonic::Status;

pub(crate) struct QueryDisclosure {
    fields: FieldScope,
    hidden_dimensions: BTreeSet<String>,
}

impl FieldScope {
    #[cfg(test)]
    pub(crate) fn query(&self, req: &QueryRequest) -> Result<QueryDisclosure, Status> {
        self.query_with_rerank(req, None)
    }

    pub(crate) fn query_with_rerank(
        &self,
        req: &QueryRequest,
        rerank: Option<&crate::turbo_bridge::rerank::RerankSpec>,
    ) -> Result<QueryDisclosure, Status> {
        let QueryRequest {
            request_id: _,
            k: _,
            selection_k: _,
            selection,
            boosts,
            scorer,
            profile: _,
            cursor: _,
            sort,
            projections,
            required_topology_generation: _,
            highlight,
            collection: _,
            collapse,
            // Document mode reads the parent_id lineage the collapse admits.
            document: _,
            explain,
            aggregate,
            // How the request is executed names no field.
            allow_partial_results: _,
            shard_timeout_ms: _,
            query_timeout_ms: _,
            include_shard_stats: _,
        } = req;
        let selection_tree = selection
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("a query needs a selection tree"))?;
        self.selection(selection_tree, *explain, 0)?;
        self.query_rerank(
            selection_tree,
            sort.is_empty(),
            highlight.is_some(),
            *explain,
            rerank,
        )?;
        self.query_boosts_and_order(boosts, sort, collapse.as_ref(), *explain)?;
        self.fetch_values(&crate::coordinator::compile_projections(projections)?, &[])?;
        if let Some(spec) = highlight {
            self.highlight(spec)?;
        }
        if let Some(aggregate) = aggregate {
            self.query_aggregate(aggregate)?;
        }
        let hidden_dimensions = self.hidden_dimensions(scorer.as_ref(), *explain)?;
        Ok(QueryDisclosure {
            fields: self.clone(),
            hidden_dimensions,
        })
    }

    fn query_boosts_and_order(
        &self,
        boosts: &[BoostQuery],
        sort: &[QuerySort],
        collapse: Option<&CollapseSpec>,
        explain: bool,
    ) -> Result<(), Status> {
        for BoostQuery {
            query,
            window: _,
            base_weight: _,
            boost_weight: _,
        } in boosts
        {
            self.search_leaf(
                query
                    .as_ref()
                    .ok_or_else(|| Status::invalid_argument("boost has no query"))?,
                explain,
            )?;
        }
        for QuerySort {
            map_key: _,
            column,
            descending: _,
        } in sort
        {
            self.dictionary(crate::sortkeys::target_field(column)?)?;
        }
        if let Some(CollapseSpec {
            map_key: _,
            column,
            inner_hits: _,
        }) = collapse
        {
            self.dictionary(crate::sortkeys::target_field(column)?)?;
        }
        Ok(())
    }

    /// Admit each bounded-value score dimension and name the ones whose
    /// column the caller may use but not see.
    fn hidden_dimensions(
        &self,
        scorer: Option<&CompositeScorer>,
        explain: bool,
    ) -> Result<BTreeSet<String>, Status> {
        let mut hidden_dimensions = BTreeSet::new();
        if let Some(CompositeScorer {
            operation: _,
            dimensions,
        }) = scorer
        {
            for ScoreDimension {
                id,
                weight: _,
                source,
                normalization: _,
                missing: _,
            } in dimensions
            {
                if let Some(score_signal::Source::BoundedValue(stage)) =
                    source.as_ref().and_then(|s| s.source.as_ref())
                {
                    self.require_use(&stage.column)?;
                    if explain {
                        self.require_disclose(&stage.column)?;
                    }
                    if !self.can_disclose(&stage.column) {
                        hidden_dimensions.insert(id.clone());
                    }
                }
            }
        }
        Ok(hidden_dimensions)
    }

    fn selection(&self, node: &SelectionQuery, explain: bool, depth: usize) -> Result<(), Status> {
        if depth > 64 {
            return Err(Status::invalid_argument("selection exceeds 64 levels"));
        }
        match node.node.as_ref() {
            Some(selection_query::Node::Search(search)) => self.search_leaf(search, explain),
            Some(selection_query::Node::Filter(FilterQuery { id: _, predicate })) => {
                match predicate.as_ref() {
                    Some(filter_query::Predicate::Cel(cel)) => {
                        self.filter(&[], crate::cel::compile_filter(cel)?.as_ref())
                    }
                    Some(filter_query::Predicate::Geo(geo)) => {
                        self.filter(std::slice::from_ref(geo), None)
                    }
                    None => Err(Status::invalid_argument("filter has no predicate")),
                }
            }
            Some(selection_query::Node::Composite(CompositeSearchStrategy {
                operator: _,
                clauses,
                scoring: _,
            })) => {
                for child in clauses {
                    self.selection(child, explain, depth + 1)?;
                }
                Ok(())
            }
            Some(selection_query::Node::Boolean(BooleanQuery {
                must,
                should,
                must_not,
                minimum_should_match: _,
                maximum_should_match: _,
                aggregate,
            })) => {
                for child in must.iter().chain(should).chain(must_not) {
                    self.selection(child, explain, depth + 1)?;
                }
                if let Some(aggregate) = aggregate {
                    self.query_aggregate(aggregate)?;
                }
                Ok(())
            }
            None => Err(Status::invalid_argument("selection has no node")),
        }
    }

    fn search_leaf(
        &self,
        SearchQuery { id: _, query }: &SearchQuery,
        explain: bool,
    ) -> Result<(), Status> {
        match query.as_ref() {
            Some(search_query::Query::Lexical(LexicalQuery {
                text: _,
                analysis: _,
                score_stages,
                phrase: _,
                prefixes,
                synonyms: _,
                synonyms_off: _,
            })) => {
                self.require_use("body")?;
                if explain || !prefixes.is_empty() {
                    self.require_disclose("body")?;
                }
                for stage in score_stages {
                    self.require_use(&stage.column)?;
                    if explain {
                        self.require_disclose(&stage.column)?;
                    }
                }
                Ok(())
            }
            Some(search_query::Query::Dense(DenseQuery {
                vector: _,
                quality: _,
                execution_mode: _,
                precision: _,
                filter_strategy: _,
                field,
                query_text: _,
                embedding_model: _,
            })) => {
                self.vector(field)?;
                if explain {
                    self.require_disclose(field)?;
                }
                Ok(())
            }
            None => Err(Status::invalid_argument("search leaf has no query")),
        }
    }

    fn query_aggregate(&self, req: &AggregateRequest) -> Result<(), Status> {
        let filters = crate::coordinator::RequestFilters::compile(&req.geo_filters, &req.filter)?;
        self.aggregate(&filters, &crate::coordinator::compile_aggregations(req)?)
    }

    pub(crate) fn rerank_candidates(&self) -> Result<(), Status> {
        self.require_use("body")
    }

    fn query_rerank(
        &self,
        selection: &SelectionQuery,
        sort_empty: bool,
        has_highlight: bool,
        explain: bool,
        rerank: Option<&crate::turbo_bridge::rerank::RerankSpec>,
    ) -> Result<(), Status> {
        let Some(spec) = rerank.filter(|spec| spec.shortlist_size > 0) else {
            return Ok(());
        };
        let Some(stage2_highlights_body) = selection_stage2_rerank(selection, sort_empty) else {
            return Ok(());
        };
        self.require_use("body")?;
        if spec.field != "body" {
            self.require_use(&spec.field)?;
        }
        if explain || (has_highlight && stage2_highlights_body) {
            self.require_disclose("body")?;
            if spec.field != "body" {
                self.require_disclose(&spec.field)?;
            }
        }
        Ok(())
    }
}

fn selection_stage2_rerank(selection: &SelectionQuery, sort_empty: bool) -> Option<bool> {
    match selection.node.as_ref()? {
        selection_query::Node::Search(leaf) => leaf_stage2_rerank(leaf, sort_empty),
        selection_query::Node::Filter(_) | selection_query::Node::Boolean(_) => None,
        selection_query::Node::Composite(composite) => match composite.operator() {
            SelectionOperator::And => and_stage2_rerank(composite, sort_empty),
            SelectionOperator::Or | SelectionOperator::Unspecified => {
                composite_stage2_rerank(composite)
            }
        },
    }
}

fn leaf_stage2_rerank(leaf: &SearchQuery, sort_empty: bool) -> Option<bool> {
    match leaf.query.as_ref()? {
        search_query::Query::Lexical(q) => {
            (sort_empty && !q.text.trim().is_empty()).then_some(false)
        }
        search_query::Query::Dense(q) => (!q.query_text.trim().is_empty()).then_some(true),
    }
}

fn and_stage2_rerank(composite: &CompositeSearchStrategy, sort_empty: bool) -> Option<bool> {
    let mut non_filters = composite
        .clauses
        .iter()
        .filter_map(|clause| clause.node.as_ref())
        .filter(|node| !matches!(node, selection_query::Node::Filter(_)));
    let first = non_filters.next()?;
    if non_filters.next().is_some() {
        return None;
    }
    match first {
        selection_query::Node::Search(leaf) => leaf_stage2_rerank(leaf, sort_empty),
        selection_query::Node::Composite(inner) => composite_stage2_rerank(inner),
        _ => None,
    }
}

fn composite_stage2_rerank(composite: &CompositeSearchStrategy) -> Option<bool> {
    let has_lexical_text = composite.clauses.iter().any(|clause| {
        matches!(
            clause.node.as_ref(),
            Some(selection_query::Node::Search(SearchQuery {
                query: Some(search_query::Query::Lexical(q)),
                ..
            })) if !q.text.trim().is_empty()
        )
    });
    has_lexical_text.then_some(true)
}

impl QueryDisclosure {
    pub(crate) fn apply(&self, response: &mut QueryResponse) {
        // Redaction is explicit even when an internal lexical adapter already
        // removed identity or dictionary details from its intermediate answer.
        let mut redacted = !self.fields.disclose_identity || !self.hidden_dimensions.is_empty();
        for hit in response.hits.iter_mut().chain(
            response
                .groups
                .iter_mut()
                .flat_map(|group| group.hits.iter_mut()),
        ) {
            if !self.fields.disclose_identity {
                hit.identity = None;
            }
            hit.dimensions
                .retain(|dimension| !self.hidden_dimensions.contains(&dimension.id));
        }
        response.synonym_expansions.retain(|expansion| {
            let keep = self.fields.can_disclose(&expansion.field);
            redacted |= !keep;
            keep
        });
        response.prefix_expansions.retain(|expansion| {
            let keep = self.fields.can_disclose(&expansion.field);
            redacted |= !keep;
            keep
        });
        response.field_details_redacted |= redacted;
    }
}
