//! What a query reads from this shard's columns beside its BM25 score: the
//! columns it has, projected values, and aggregates over a shard without an
//! index. The flat and the fused run share it.

use crate::node::*;
use crate::scorefn::NumericRead;

/// Whether `req` asks for a count or a fold over its matched documents.
pub(super) fn asks_aggregates(req: &Bm25QueryRequest) -> bool {
    !req.facet_fields.is_empty()
        || !req.map_facet_fields.is_empty()
        || !req.range_facet_fields.is_empty()
        || !req.stats_fields.is_empty()
        || !req.cardinality_fields.is_empty()
}

/// Every aggregate `req` asks for, from a shard that has none of the fields.
pub(super) fn empty_aggregates(req: &Bm25QueryRequest) -> Bm25QueryResponse {
    Bm25QueryResponse {
        facets: req
            .facet_fields
            .iter()
            .map(|name| (name.clone(), None))
            .chain(
                req.map_facet_fields
                    .iter()
                    .map(|map| (map.column.clone(), Some(map.key.clone()))),
            )
            .map(|(field, key)| crate::pb::FacetFieldCounts {
                field,
                map_key: key,
                ..Default::default()
            })
            .collect(),
        range_facets: unknown_range_counts(&req.range_facet_fields),
        stats: req
            .stats_fields
            .iter()
            .map(|field| crate::pb::ColumnStats {
                field: field.clone(),
                ..Default::default()
            })
            .collect(),
        distinct: req
            .cardinality_fields
            .iter()
            .map(|field| crate::pb::FacetDistinct {
                field: field.clone(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// Which columns of the score stages, geo filters, filter and projections
/// this shard has.
pub(super) fn known_columns(
    req: &Bm25QueryRequest,
    stages: &[ScoreStageSpec],
    store: Option<&Bm25Shard>,
    response: &mut Bm25QueryResponse,
) {
    response.stage_columns_known = match store {
        Some(store) => store
            .resolve_chain(stages)
            .stages
            .iter()
            .map(|stage| stage.column.is_some())
            .collect(),
        None => vec![false; stages.len()],
    };
    (response.geo_columns_known, response.filter_columns_known) =
        filter_known_flags(store, &req.geo_filters, req.filter.as_ref());
    let mut leaves = Vec::new();
    for projection in &req.projections {
        if let Some(expression) = projection.expr.as_ref() {
            crate::values::column_leaves(expression, &mut leaves);
        }
    }
    response.projection_leaves_known = store.map_or_else(
        || vec![false; leaves.len()],
        |store| {
            leaves
                .iter()
                .map(|leaf| crate::values::leaf_known(leaf, store))
                .collect()
        },
    );
}

/// The request's projections over this shard's columns, their types noted
/// in `response`.
pub(super) fn resolve_projections(
    req: &Bm25QueryRequest,
    store: Option<&Bm25Shard>,
    response: &mut Bm25QueryResponse,
) -> Result<Vec<crate::values::ResolvedValue>, Status> {
    let empty = crate::values::NumericTypes {
        numerics: &[],
        integers: &[],
        unsigned_integers: &[],
        map_numerics: &[],
        map_integers: &[],
        map_unsigned_integers: &[],
        facets: &[],
    };
    let columns: &dyn crate::values::ColumnLookup =
        store.map_or(&empty as &dyn crate::values::ColumnLookup, |store| store);
    let (projections, types) =
        req.projections
            .iter()
            .map(|projection| {
                let expression = projection.expr.as_ref().ok_or_else(|| {
                    Status::invalid_argument("projection: empty compiled expression")
                })?;
                crate::values::resolve(expression, columns)
                    .map_err(Status::from)
                    .map(|(value, ty)| (value, crate::pb::ScalarValueType::from(ty) as i32))
            })
            .collect::<Result<Vec<_>, Status>>()?
            .into_iter()
            .unzip();
    response.projection_types = types;
    Ok(projections)
}

/// A hit's projected values, in request order.
pub(super) fn projected_row(
    projections: &[crate::values::ResolvedValue],
    store: &Bm25Shard,
    doc_id: u32,
) -> Vec<crate::pb::ProjectedValue> {
    let columns = ShardNumericRead(store);
    let columns: &dyn NumericRead = &columns;
    projections
        .iter()
        .map(|value| projected_value(crate::values::eval(value, doc_id, columns), store))
        .collect()
}
