//! Paging a candidate pool, plainly or collapsed into groups.

use std::collections::HashMap;

use tonic::Status;

use super::cursor::{page, Boundary, Cursor, Cut};
use super::refuse;
use super::response::{fill_projected, ms};
use super::run::Base;
use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::QueryHit;

/// What a page step produced: the page, or the depth a single-leaf
/// collapse must re-run at to find its groups.
pub(super) enum Paged {
    Done(Page),
    Deepen(u32),
}

/// The page a step cut.
pub(super) struct Page {
    pub(super) hits: Vec<QueryHit>,
    pub(super) groups: Vec<crate::pb::QueryGroup>,
    pub(super) next: String,
    pub(super) executed: String,
    /// `QueryResponse.rows_before_cursor`.
    pub(super) before_cursor: u32,
    /// The rank at which the cursor's boundary stands now, when rows before
    /// it left this page short and the request is to be searched again that
    /// much deeper. The page is the one in hand: it is served as it is when
    /// that search gives no answer.
    pub(super) again: Option<u32>,
}

/// A collapse group's identity: an integer or a facet term.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum GroupKey {
    Integer(i64),
    UnsignedInteger(u64),
    Text(String),
}

impl GroupKey {
    fn to_value(&self) -> crate::pb::SortValue {
        match self {
            GroupKey::Integer(i) => crate::sortkeys::Value::Integer(*i).to_pb(),
            GroupKey::UnsignedInteger(i) => crate::sortkeys::Value::UnsignedInteger(*i).to_pb(),
            GroupKey::Text(t) => crate::sortkeys::Value::Text(t.clone()).to_pb(),
        }
    }
}

/// The collapse key of every candidate: the lineage keys through the
/// parent resolver, a column through the value seam (an i64 or facet
/// column; a double or bool is not a group identity). A candidate
/// without a value is absent.
async fn collapse_keys(
    coordinator: &CoordinatorServiceImpl,
    selector: &crate::pb::CollapseSpec,
    ids: &[u64],
) -> Result<HashMap<u64, GroupKey>, Status> {
    let column = crate::sortkeys::target_name(&selector.column, selector.map_key.as_deref());
    let mut keys = HashMap::with_capacity(ids.len());
    if selector.map_key.is_none() && (column == "parent_id" || column == "group_id") {
        for (id, v) in coordinator.lineage_key(ids, &column).await? {
            keys.insert(id, GroupKey::UnsignedInteger(v));
        }
        return Ok(keys);
    }
    let compiled = vec![crate::pb::CompiledProjection {
        name: column.clone(),
        expr: Some(crate::pb::ValueExpr {
            expr: Some(
                match crate::sortkeys::map_read(&selector.column, selector.map_key.as_deref()) {
                    Some(map) => crate::pb::value_expr::Expr::Map(map),
                    None => crate::pb::value_expr::Expr::Column(column.clone()),
                },
            ),
        }),
    }];
    let fetched = coordinator.fetch_values(ids, &compiled, &[]).await?;
    if fetched.projection_types.iter().any(|ty| {
        matches!(
            ty,
            crate::pb::ScalarValueType::Number | crate::pb::ScalarValueType::Boolean
        )
    }) {
        return Err(refuse(format!(
            "collapse by {column:?}: a double or bool column is not a group identity"
        )));
    }
    for (id, values) in fetched.rows {
        let Some(value) = values.first().and_then(|v| v.value.as_ref()) else {
            continue;
        };
        keys.insert(id, group_key(value, &column)?);
    }
    Ok(keys)
}

fn group_key(value: &crate::pb::projected_value::Value, column: &str) -> Result<GroupKey, Status> {
    match value {
        crate::pb::projected_value::Value::UintValue(v) => Ok(GroupKey::UnsignedInteger(*v)),
        crate::pb::projected_value::Value::IntValue(i) => Ok(GroupKey::Integer(*i)),
        crate::pb::projected_value::Value::StringValue(t) => Ok(GroupKey::Text(t.clone())),
        crate::pb::projected_value::Value::DoubleValue(_) => Err(refuse(format!(
            "collapse by {column:?}: a double column is not a group identity; \
             collapse by an i64 or facet column, or by parent_id / group_id"
        ))),
        crate::pb::projected_value::Value::BoolValue(_) => Err(refuse(format!(
            "collapse by {column:?}: a bool is not a group identity; collapse by an \
             i64 or facet column, or by parent_id / group_id"
        ))),
    }
}

/// One page step over a fetched pool: `pool_depth` is how deep the pool
/// was fetched, `may_deepen` whether a single-leaf collapse may re-run
/// deeper when the pool holds too few groups, and `page_may_deepen`
/// whether a page that rows before its cursor left short may.
pub(super) struct PageStep<'a> {
    pub(super) base: &'a Base<'a>,
    pub(super) cursor: Option<&'a Cursor>,
    pub(super) pool_depth: u32,
    pub(super) may_deepen: bool,
    pub(super) page_may_deepen: bool,
}

impl PageStep<'_> {
    /// The rank to search this request again from, when `cut` is short of
    /// its page only because rows came to stand before the boundary, and
    /// a search that much deeper is within the limits, one of the few a
    /// request gets, and likely to end in the request's time: twice what
    /// this run took is left of it.
    fn search_deeper(&self, cut: &Cut, k: u32, pool_full: bool) -> Option<u32> {
        let base = self.base;
        if !self.page_may_deepen || !base.deeper.may_run_again() {
            return None;
        }
        let depth = cut.depth_of_whole_page(k, self.pool_depth, pool_full)?;
        let within = base.coordinator.check_depth(depth, "cursor depth").is_ok()
            && base.coordinator.has_time_for(base.t_total.elapsed());
        within.then_some(cut.boundary)
    }

    /// What a cursor whose row the pool lacks means. A dense leaf's walk
    /// can miss a row it found for the page before, and its pool is in the
    /// order of the scores, so its page starts at the row's place. Any
    /// other pool holds every row it held before, or the corpus changed.
    fn boundary(&self) -> Boundary {
        match self.base.plan.shape {
            super::selection::Shape::Dense { .. } => Boundary::MayBeMissed,
            _ => Boundary::MustBeThere,
        }
    }

    /// The page as it is served: rows found before the cursor are counted
    /// and the answer says so.
    fn served(&self, cut: &Cut) -> u32 {
        let before = cut.found_before(self.cursor);
        if before > 0 {
            let stage = self.base.plan.shape.stage();
            self.base.coordinator.rows_before_cursor(stage, before);
        }
        before
    }
}

/// The candidate pool as collapse groups, in first-appearance order;
/// the pool's order is the selection's order, so the first hit of a
/// group is its best.
struct Grouped {
    index: HashMap<GroupKey, usize>,
    groups: Vec<(GroupKey, Vec<QueryHit>)>,
}

fn group_hits(hits: Vec<QueryHit>, keys: &HashMap<u64, GroupKey>) -> Grouped {
    let mut index: HashMap<GroupKey, usize> = HashMap::new();
    let mut groups: Vec<(GroupKey, Vec<QueryHit>)> = Vec::new();
    for hit in hits {
        let Some(key) = keys.get(&hit.doc_id) else {
            continue;
        };
        match index.get(key) {
            Some(&g) => groups[g].1.push(hit),
            None => {
                index.insert(key.clone(), groups.len());
                groups.push((key.clone(), vec![hit]));
            }
        }
    }
    Grouped { index, groups }
}

/// The page of a request without a collapse, with the rank to search it
/// again from when rows before its cursor left it short.
fn plain_page(
    step: &PageStep<'_>,
    hits: Vec<QueryHit>,
    executed: String,
    pool_full: bool,
) -> Result<Paged, Status> {
    let k = effective_k(step.base);
    let mut cut = page(hits, k, step.cursor, step.boundary(), pool_full)?;
    let again = step.search_deeper(&cut, k, pool_full);
    if step.base.req.k == 0 {
        cut.next.clear();
    }
    Ok(Paged::Done(Page {
        before_cursor: step.served(&cut),
        hits: cut.hits,
        groups: Vec::new(),
        next: cut.next,
        executed,
        again,
    }))
}

/// Cut the page, or collapse the candidate pool into groups and cut
/// the page of groups. A full pool that holds too few groups either
/// deepens (a single leaf) or refuses naming selection_k (a fixed
/// pool).
pub(super) async fn page_or_collapse(
    step: &PageStep<'_>,
    hits: Vec<QueryHit>,
    executed: String,
    prof: &mut Option<crate::pb::QueryProfile>,
) -> Result<Paged, Status> {
    let req = step.base.req;
    let k = effective_k(step.base);
    let pool_full = hits.len() as u64 >= u64::from(step.pool_depth);
    let Some(collapse) = req.collapse.as_ref() else {
        return plain_page(step, hits, executed, pool_full);
    };
    let t0 = std::time::Instant::now();
    let ids: Vec<u64> = hits.iter().map(|h| h.doc_id).collect();
    let keys = collapse_keys(step.base.coordinator, collapse, &ids).await?;
    let grouped = group_hits(hits, &keys);
    if pool_full {
        if let Some(depth) = short_pool(step, collapse, grouped.groups.len())? {
            return Ok(Paged::Deepen(depth));
        }
    }
    let reps: Vec<QueryHit> = grouped
        .groups
        .iter()
        .map(|(_, hits)| hits[0].clone())
        .collect();
    // A full pool proves no end: a page of groups that groups before the
    // boundary left short keeps its cursor.
    let cut = page(reps, k, step.cursor, Boundary::MustBeThere, pool_full)?;
    let before_cursor = step.served(&cut);
    let (page_reps, mut next) = (cut.hits, cut.next);
    if req.k == 0 {
        next.clear();
    }
    // Document mode lists every pool chunk; expansion adds the rest.
    let listed = if req.document.is_some() {
        usize::MAX
    } else {
        collapse.inner_hits.max(1) as usize
    };
    // A shard the request went on without may hold more of any group.
    let whole = step.base.coordinator.answer_is_whole();
    let mut out_groups = Vec::with_capacity(page_reps.len());
    for rep in &page_reps {
        let g = grouped.index[keys.get(&rep.doc_id).expect("a representative has a key")];
        let (key, members) = &grouped.groups[g];
        let pool_hits = members.len();
        let mut listed_hits: Vec<QueryHit> = members.iter().take(listed).cloned().collect();
        for (i, hit) in listed_hits.iter_mut().enumerate() {
            hit.rank = (i + 1) as u32;
        }
        out_groups.push(crate::pb::QueryGroup {
            key: Some(key.to_value()),
            hits: listed_hits,
            complete: whole && (pool_hits >= listed || !pool_full),
            pool_hits: pool_hits as u32,
            document_chunks: 0,
            pool_missed_best_chunk: None,
            best_chunk_score: None,
        });
    }
    if let Some(p) = prof.as_mut() {
        p.collapse_ms = ms(t0);
    }
    Ok(Paged::Done(Page {
        hits: page_reps,
        groups: out_groups,
        next,
        executed: format!("{executed}+collapse"),
        before_cursor,
        again: None,
    }))
}

/// A full pool's verdict on its group count: the depth to re-run at
/// when it holds fewer groups than the page needs and may deepen, and
/// `None` when the pool serves the page. A pool that may not deepen
/// refuses, and so does a pool already at max_k (the principal's or the
/// coordinator's): groups past it may exist, so a short page served from
/// it would claim an end it cannot prove.
fn short_pool(
    step: &PageStep<'_>,
    collapse: &crate::pb::CollapseSpec,
    group_count: usize,
) -> Result<Option<u32>, Status> {
    let pool_depth = step.pool_depth;
    let k = effective_k(step.base);
    let needed = u64::from(step.cursor.map_or(0, |c| c.rank)) + u64::from(k);
    if group_count as u64 >= needed {
        return Ok(None);
    }
    let max_k = step.base.coordinator.max_k();
    if step.may_deepen && pool_depth < max_k {
        return Ok(Some(pool_depth.saturating_mul(2).min(max_k)));
    }
    if step.may_deepen {
        // `check_depth` picks the code and names whose limit it is: the
        // principal's quota (RESOURCE_EXHAUSTED) or the coordinator's
        // max_k (INVALID_ARGUMENT).
        let deeper = pool_depth.saturating_add(1);
        let limit = match step.base.coordinator.check_depth(deeper, "collapse depth") {
            Err(status) => status,
            Ok(_) => Status::internal(format!(
                "a collapse pool at max_k={max_k} found depth {deeper} within its limit"
            )),
        };
        return Err(Status::new(
            limit.code(),
            format!(
                "the collapse pool holds {group_count} groups by {:?} at depth {pool_depth}, \
                 fewer than the {needed} the page needs, and groups past that depth may exist; \
                 a short page would claim an end it cannot prove ({}); lower k or the cursor \
                 depth",
                crate::sortkeys::target_name(&collapse.column, collapse.map_key.as_deref()),
                limit.message()
            ),
        ));
    }
    if !step.may_deepen {
        let target = crate::sortkeys::target_name(&collapse.column, collapse.map_key.as_deref());
        let tail = if step.cursor.is_some() {
            "deepening it would change the ranking under the cursor; \
             re-run from the first page with a larger selection_k"
        } else {
            "deepening a fixed pool would change its ranking; \
             re-run with a larger selection_k"
        };
        return Err(Status::failed_precondition(format!(
            "the selection_k = {pool_depth} candidate pool holds {group_count} groups by \
             {target:?}, fewer than the {needed} the page needs; {tail}"
        )));
    }
    Ok(None)
}

fn effective_k(base: &Base<'_>) -> u32 {
    if base.req.k == 0 {
        base.coordinator.max_k()
    } else {
        base.req.k
    }
}

/// Projections on the listed inner hits, the same seam the page's hits
/// use.
pub(super) async fn fill_projected_groups(
    coordinator: &CoordinatorServiceImpl,
    compiled: &[crate::pb::CompiledProjection],
    groups: &mut [crate::pb::QueryGroup],
    prof: &mut Option<crate::pb::QueryProfile>,
) -> Result<(), Status> {
    if compiled.is_empty() || groups.is_empty() {
        return Ok(());
    }
    let mut all: Vec<QueryHit> = groups.iter().flat_map(|g| g.hits.iter().cloned()).collect();
    fill_projected(coordinator, compiled, &mut all, prof).await?;
    let mut filled = all.into_iter();
    for group in groups.iter_mut() {
        for hit in &mut group.hits {
            if let Some(f) = filled.next() {
                hit.projected = f.projected;
            }
        }
    }
    Ok(())
}
