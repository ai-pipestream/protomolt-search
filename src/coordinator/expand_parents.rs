//! Document-mode expansion: every admitted chunk of a set of
//! parent documents, gathered from every shard and checked before use.

use super::*;

/// One parent document's admitted chunks across every shard.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExpandedDocument {
    /// `(doc_id, span_start)`, ascending by doc id.
    pub chunks: Vec<(u64, u32)>,
}

/// Running per-parent totals while shard replies arrive.
struct ExpandMerge {
    requested: HashMap<u64, ExpandedDocument>,
    counts: HashMap<u64, u64>,
    owners: HashMap<u64, usize>,
    max_chunks: u32,
}

impl ExpandMerge {
    fn new(parent_ids: &[u64], max_chunks: u32) -> Self {
        Self {
            requested: parent_ids
                .iter()
                .map(|&parent| (parent, ExpandedDocument::default()))
                .collect(),
            counts: HashMap::with_capacity(parent_ids.len()),
            owners: HashMap::new(),
            max_chunks,
        }
    }

    /// Checks one shard's reply and folds it in. A reply that names an
    /// unrequested parent, repeats one, lists rows that disagree with its
    /// count, lists rows outside its own slot range or out of order, or
    /// claims a row another shard owns is refused.
    fn add(
        &mut self,
        shard: usize,
        response: &crate::pb::ExpandParentsResponse,
    ) -> Result<(), Status> {
        let lo = response.slot_offset;
        let hi = lo
            .checked_add(response.document_slots)
            .ok_or_else(|| Status::failed_precondition("expand response: slot range overflows"))?;
        let mut seen = std::collections::HashSet::new();
        for parent in &response.parents {
            let Some(document) = self.requested.get_mut(&parent.parent_id) else {
                return Err(Status::failed_precondition(
                    "expand response returned an unrequested parent",
                ));
            };
            if !seen.insert(parent.parent_id) {
                return Err(Status::failed_precondition(
                    "expand response listed a parent twice",
                ));
            }
            check_rows(parent, self.max_chunks, lo, hi)?;
            for row in &parent.rows {
                if self.owners.insert(row.doc_id, shard).is_some() {
                    return Err(Status::failed_precondition(
                        "expand response returned duplicate row ownership",
                    ));
                }
                document.chunks.push((row.doc_id, row.span_start));
            }
            *self.counts.entry(parent.parent_id).or_default() += u64::from(parent.admitted_rows);
        }
        Ok(())
    }

    /// The documents, or a refusal naming the first parent (in request
    /// order) whose chunks summed over every shard exceed the cap. The
    /// check uses the summed count, so it refuses the same parents on any
    /// shard layout.
    fn finish(mut self, parent_ids: &[u64]) -> Result<HashMap<u64, ExpandedDocument>, Status> {
        for parent in parent_ids {
            let count = self.counts.get(parent).copied().unwrap_or(0);
            if count > u64::from(self.max_chunks) {
                return Err(Status::failed_precondition(format!(
                    "document mode: parent {parent} has {count} admitted chunks, more than \
                     max_chunks_per_document ({}); raise the limit or narrow the filter \
                     (documents are never cut short)",
                    self.max_chunks
                )));
            }
        }
        for document in self.requested.values_mut() {
            document.chunks.sort_unstable_by_key(|&(doc_id, _)| doc_id);
        }
        Ok(self.requested)
    }
}

/// One parent entry's internal consistency against its shard's reply.
fn check_rows(
    parent: &crate::pb::ExpandedParent,
    max_chunks: u32,
    lo: u64,
    hi: u64,
) -> Result<(), Status> {
    if parent.admitted_rows == 0 {
        return Err(Status::failed_precondition(
            "expand response listed a parent with no admitted rows",
        ));
    }
    let listed = parent.rows.len() as u64;
    let expected = if parent.admitted_rows > max_chunks {
        0
    } else {
        u64::from(parent.admitted_rows)
    };
    if listed != expected {
        return Err(Status::failed_precondition(format!(
            "expand response for parent {} lists {listed} rows against a count of {}",
            parent.parent_id, parent.admitted_rows
        )));
    }
    let mut previous = None;
    for row in &parent.rows {
        if row.doc_id < lo || row.doc_id >= hi {
            return Err(Status::failed_precondition(
                "expand response returned a row outside its shard's slots",
            ));
        }
        if previous.is_some_and(|p| p >= row.doc_id) {
            return Err(Status::failed_precondition(
                "expand response rows are not strictly ascending",
            ));
        }
        previous = Some(row.doc_id);
    }
    Ok(())
}

impl CoordinatorServiceImpl {
    /// Every admitted chunk of each parent in `parent_ids`, across every
    /// shard, under the query's admitted read versions when bound. Rows
    /// pass the mandatory view and `filters`. Refuses by name when a
    /// parent's chunks, summed over every shard, exceed `max_chunks`.
    pub async fn expand_parents(
        &self,
        parent_ids: &[u64],
        filters: &RequestFilters,
        max_chunks: u32,
    ) -> Result<HashMap<u64, ExpandedDocument>, Status> {
        if max_chunks == 0 {
            return Err(Status::invalid_argument(
                "document mode: max_chunks_per_document is required and must be nonzero",
            ));
        }
        if parent_ids.is_empty() {
            return Ok(HashMap::new());
        }
        if let Some(fields) = &self.field_permissions {
            fields.dictionary("parent_id")?;
            fields.filter(&filters.geo, filters.tree.as_ref())?;
        }
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut visibility_known = vec![false; scope.column_count()];
        let mask = self
            .document_visibility
            .is_none()
            .then(|| self.shard_mask(filters.tree.as_ref()))
            .flatten();
        let deadline = self.fanout_deadline();
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if mask.as_ref().is_some_and(|m| m.skipped[shard]) {
                continue;
            }
            let claim = self
                .query_read_versions
                .as_ref()
                .map(|claims| claims[shard])
                .unwrap_or_default();
            let request = crate::pb::ExpandParentsRequest {
                parent_ids: parent_ids.to_vec(),
                visibility: self.document_visibility.clone(),
                expected_stats_epoch: claim.epoch,
                expected_stats_incarnation: claim.incarnation(),
                filter: Self::shard_filter_tree(filters, mask.as_ref(), shard),
                geo_filters: filters.geo.clone(),
                max_rows_per_parent: max_chunks,
            };
            let client = self.node_client(node);
            let asked = self.shard_call(shard, deadline);
            tasks.push((
                shard,
                tokio::spawn(async move {
                    let mut client = client?;
                    let call = client.expand_parents(request);
                    asked.answer("parent expansion", call).await
                }),
            ));
        }
        let mut known = Self::filter_known(filters, mask.as_ref());
        let mut merge = ExpandMerge::new(parent_ids, max_chunks);
        for (shard, task) in tasks {
            let response = task
                .await
                .map_err(|e| Status::internal(format!("parent expansion task failed: {e}")))??;
            known.merge_shard(
                shard,
                &response.geo_columns_known,
                &response.filter_columns_known,
            )?;
            self.check_read_view(shard, &scope, &response, &mut visibility_known)?;
            merge.add(shard, &response)?;
        }
        self.check_visibility_columns(&visibility_known)?;
        known.refuse_unknown(filters)?;
        merge.finish(parent_ids)
    }
}

#[cfg(test)]
#[path = "expand_parents_tests.rs"]
mod tests;
