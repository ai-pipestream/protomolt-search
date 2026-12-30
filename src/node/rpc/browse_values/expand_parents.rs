//! Parent expansion for document mode: every admitted row of the
//! requested parent documents on this shard.

use std::collections::HashMap;

use super::documents::physical_span;
use crate::node::*;
use crate::pb::{ExpandParentsRequest, ExpandParentsResponse, ExpandedParent, ExpandedRow};

/// The high bit marks a row without lineage, which is its own parent
/// (`ResolveParents` and the collapse scans use the same domain).
const SELF_PARENT_TAG: u64 = 1 << 63;

/// Validates the parent list: non-empty and distinct.
fn parent_order(parent_ids: &[u64]) -> Result<HashMap<u64, usize>, Status> {
    if parent_ids.is_empty() {
        return Err(Status::invalid_argument(
            "ExpandParents: parent_ids is empty",
        ));
    }
    let mut order = HashMap::with_capacity(parent_ids.len());
    for (position, &parent) in parent_ids.iter().enumerate() {
        if order.insert(parent, position).is_some() {
            return Err(Status::invalid_argument(format!(
                "ExpandParents: parent {parent} is listed twice"
            )));
        }
    }
    Ok(order)
}

/// Rows gathered per requested parent, in request position order.
struct Gathered {
    rows: Vec<Vec<ExpandedRow>>,
}

impl Gathered {
    fn new(parents: usize) -> Self {
        Self {
            rows: vec![Vec::new(); parents],
        }
    }

    fn push(&mut self, position: usize, doc_id: u64, span_start: u32) {
        self.rows[position].push(ExpandedRow { doc_id, span_start });
    }

    /// The response entries: parents with at least one admitted row, in
    /// request order, rows ascending by doc id, and no rows past the cap.
    fn finish(self, parent_ids: &[u64], max_rows: u32) -> Result<Vec<ExpandedParent>, Status> {
        let mut parents = Vec::new();
        for (position, mut rows) in self.rows.into_iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            let admitted_rows = u32::try_from(rows.len()).map_err(|_| {
                Status::resource_exhausted("ExpandParents: a parent holds more than u32::MAX rows")
            })?;
            if admitted_rows > max_rows {
                rows.clear();
            } else {
                rows.sort_unstable_by_key(|row| row.doc_id);
            }
            parents.push(ExpandedParent {
                parent_id: parent_ids[position],
                admitted_rows,
                rows,
            });
        }
        Ok(parents)
    }
}

/// What a row walk needs from the held shard state.
struct ExpandWalk<'a> {
    guard: &'a ShardState,
    read: &'a RowsRead,
    /// Rows the view, the filters and the live set admit, over the
    /// document store's slots; `None` admits every such slot.
    allow: Option<crate::boolean_bits::Bits>,
    /// Whether rows outside the document store (vector-only rows) can be
    /// admitted at all: only when nothing restricts membership.
    unrestricted: bool,
    offset: u64,
    rows: u64,
}

impl ExpandWalk<'_> {
    fn admits(&self, local: u64) -> bool {
        if local >= self.rows || self.read.is_deleted(local as usize) {
            return false;
        }
        if local >= self.read.documents(self.guard) as u64 {
            return self.unrestricted;
        }
        self.allow
            .as_ref()
            .is_none_or(|allow| allow.test(local as usize))
    }

    /// Each lineage parent's rows from the shard's parent index, plus a
    /// direct lookup for each self-parented row: the cost follows the
    /// rows returned, not the rows stored.
    fn gather(&self, order: &HashMap<u64, usize>) -> Result<Gathered, Status> {
        let mut gathered = Gathered::new(order.len());
        let store = self.guard.bm25.as_ref();
        let index = store.map(Bm25Shard::as_index);
        // A row whose document came after the read had no lineage in it, and
        // was its own parent.
        let documents = self.read.documents(self.guard) as u64;
        for (&parent, &position) in order {
            let Some(store) = store.filter(|_| parent & SELF_PARENT_TAG == 0) else {
                continue;
            };
            let mut rows = Vec::new();
            store.visit_parent_rows(parent, &mut |local| rows.push(local));
            for local in rows.into_iter().filter(|&row| u64::from(row) < documents) {
                let lineage = index
                    .and_then(|index| index.lineage(local))
                    .filter(|lineage| lineage.parent_id == parent)
                    .ok_or_else(|| {
                        Status::internal(format!(
                            "ExpandParents: the parent index lists row {local} under parent \
                             {parent}, but the row's lineage disagrees"
                        ))
                    })?;
                if self.admits(u64::from(local)) {
                    gathered.push(position, self.offset + u64::from(local), lineage.span_start);
                }
            }
        }
        for (&parent, &position) in order {
            if parent & SELF_PARENT_TAG == 0 {
                continue;
            }
            let doc_id = parent & !SELF_PARENT_TAG;
            let Some(local) = doc_id.checked_sub(self.offset) else {
                continue;
            };
            let has_lineage = u32::try_from(local)
                .ok()
                .filter(|&row| u64::from(row) < documents)
                .and_then(|local| index.and_then(|index| index.lineage(local)))
                .is_some();
            if !has_lineage && self.admits(local) {
                gathered.push(position, doc_id, 0);
            }
        }
        Ok(gathered)
    }
}

impl NodeServiceImpl {
    fn expand_parent_rows(
        &self,
        req: ExpandParentsRequest,
    ) -> Result<Response<ExpandParentsResponse>, Status> {
        if req.max_rows_per_parent == 0 {
            return Err(Status::invalid_argument(
                "ExpandParents: max_rows_per_parent is required and must be nonzero",
            ));
        }
        let order = parent_order(&req.parent_ids)?;
        let scope = crate::visibility::VisibilityScope::new(req.visibility.as_ref())?;
        if let Some(filter) = &req.filter {
            crate::filter::validate_filter(filter)?;
        }
        let tree =
            crate::visibility::intersect_filter(req.visibility.as_ref(), req.filter.clone())?;
        let regions = validate_geo_filters(&req.geo_filters)?;
        let guard = read_shard(&self.state);
        let (read, stats_epoch) = guard.rows_and_epoch(
            AsOf::named(req.as_of.as_ref(), self.config.slot_offset),
            req.expected_stats_epoch,
            &req.expected_stats_incarnation,
        )?;
        let (geo_columns_known, filter_columns_known) =
            filter_known_flags(guard.bm25.as_ref(), &req.geo_filters, req.filter.as_ref());
        let (_, visibility_columns_known) = filter_known_flags(
            guard.bm25.as_ref(),
            &[],
            req.visibility
                .as_ref()
                .and_then(|view| view.filter.as_ref()),
        );
        let (_, allow, _) = resolve_shard_filters(
            guard.bm25.as_ref(),
            read.deleted.clone(),
            read.documents(&guard),
            ShardFilterInputs {
                geo: &req.geo_filters,
                regions: &regions,
                tree: tree.as_ref(),
            },
            self.knobs.segment_pruning(),
            None,
        )?;
        let slot_offset = self.config.slot_offset;
        let document_slots = physical_span(&guard);
        let walk = ExpandWalk {
            guard: &guard,
            read: &read,
            allow,
            unrestricted: tree.is_none() && req.geo_filters.is_empty(),
            offset: slot_offset,
            rows: read.rows(&guard),
        };
        let parents = walk
            .gather(&order)?
            .finish(&req.parent_ids, req.max_rows_per_parent)?;
        Ok(Response::new(ExpandParentsResponse {
            parents,
            stats_epoch,
            stats_incarnation: guard.stats_incarnation.bytes()?,
            visibility_fingerprint: scope.fingerprint().to_vec(),
            visibility_columns_known,
            filter_columns_known,
            geo_columns_known,
            slot_offset,
            document_slots,
        }))
    }

    pub(in crate::node::rpc) async fn handle_expand_parents(
        &self,
        request: Request<ExpandParentsRequest>,
    ) -> Result<Response<ExpandParentsResponse>, Status> {
        crate::metrics::timed(Route::ExpandParents, request, |request| async move {
            self.expand_parent_rows(request.into_inner())
        })
        .await
    }
}
