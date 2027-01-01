//! Health and shard-layout merges across children.

use std::cmp::Ordering;

use tonic::{Request, Response, Status};

use crate::pb::{HealthRequest, HealthResponse};

use super::{grpc_timeout, RelayService};
use crate::slot_range::rows_of;

/// The children in slot order, given each one's `(offset, span)`, refused by
/// name when a child's range overlaps the next or, unless `gaps_allowed`,
/// leaves a gap before it. A child asked nothing has no range here and is in
/// no order. An answer that goes on without some node has gaps where that
/// node's slots are.
pub(super) fn slot_order(
    children: &[String],
    ranges: &[Option<(u64, u64)>],
    gaps_allowed: bool,
) -> Result<Vec<usize>, Status> {
    let mut held: Vec<(usize, u64, u64)> = ranges
        .iter()
        .enumerate()
        .filter_map(|(child, range)| range.map(|(offset, span)| (child, offset, span)))
        .collect();
    held.sort_by_key(|&(_, offset, _)| offset);
    let name = |child: usize| children.get(child).map_or("", String::as_str);
    for pair in held.windows(2) {
        let ((a, offset, span), (b, next, _)) = (pair[0], pair[1]);
        let end = offset.checked_add(span).ok_or_else(|| {
            Status::failed_precondition(format!("relay: child {a}'s slot range overflows"))
        })?;
        let relation = match end.cmp(&next) {
            Ordering::Greater => "overlaps",
            Ordering::Less if !gaps_allowed => "leaves a gap before",
            _ => continue,
        };
        return Err(Status::failed_precondition(format!(
            "relay: child {a} ({}) covers slots {offset}..{end} and {relation} child {b} ({}) \
             at slot {next}; a relay serves contiguous children only, so the range the parent \
             derives from one health report is real",
            name(a),
            name(b),
        )));
    }
    Ok(held.into_iter().map(|(child, _, _)| child).collect())
}

/// The one embedding the children hold, an empty child that states none
/// aside (see `vector::uniform_embedding`).
fn health_embedding(
    reports: &[HealthResponse],
) -> Result<Option<crate::pb::VectorEmbedding>, Status> {
    let named = |e: Option<&crate::pb::VectorEmbedding>| {
        e.map_or("no embedding".to_string(), crate::mapped_vector::describe)
    };
    let mut held: Option<(usize, Option<&crate::pb::VectorEmbedding>)> = None;
    for (shard, report) in reports.iter().enumerate() {
        let seen = report.vector_embedding.as_ref();
        if seen.is_none() && report.num_vectors == 0 {
            continue;
        }
        match held {
            Some((_, first)) if first == seen => {}
            Some((at, first)) => {
                return Err(Status::failed_precondition(format!(
                    "relay: child {shard} holds {} while child {at} holds {}",
                    named(seen),
                    named(first)
                )))
            }
            None => held = Some((shard, seen)),
        }
    }
    Ok(held.and_then(|(_, embedding)| embedding.cloned()))
}

/// Merge the children's health into the one shard the parent sees.
/// Refuses by name when the children's slot ranges are not contiguous
/// (a gap or an overlap would make the parent's derived range a lie),
/// when they disagree on the provider identity, or when there are none.
pub fn merge_health(
    collection: &str,
    children: &[String],
    reports: &[HealthResponse],
) -> Result<HealthResponse, Status> {
    if reports.is_empty() {
        return Err(Status::failed_precondition(
            "relay: a relay coordinator has no children",
        ));
    }
    let ranges: Vec<Option<(u64, u64)>> = reports
        .iter()
        .map(|report| Some((report.slot_offset, rows_of(report))))
        .collect();
    let order = slot_order(children, &ranges, false)?;
    let first = &reports[order[0]];
    let last = &reports[*order.last().expect("non-empty")];
    let mut merged = HealthResponse {
        collection: collection.to_string(),
        slot_offset: first.slot_offset,
        // The children are contiguous, so the relay's range ends where the
        // last child's does; it has a limit only when every child has one.
        slot_limit: reports
            .iter()
            .all(|report| report.slot_limit.is_some())
            .then_some(last.slot_limit)
            .flatten(),
        dim: first.dim,
        bits_per_dimension: first.bits_per_dimension,
        vector_backend: first.vector_backend.clone(),
        scoring_fingerprint: first.scoring_fingerprint.clone(),
        quality_contract: first.quality_contract.clone(),
        vector_embedding: health_embedding(reports)?,
        exact_vectors_available: true,
        exact_vectors_mmap: true,
        ..Default::default()
    };
    merged.holds_vectors = reports.iter().any(|report| report.holds_vectors);
    merged.log_trouble = order
        .iter()
        .find_map(|&child| reports[child].log_trouble.clone());
    for (shard, report) in reports.iter().enumerate() {
        same_score_space(&merged, report, shard, order[0])?;
        if report.dim != 0 && merged.dim != 0 && report.dim != merged.dim {
            return Err(Status::failed_precondition(format!(
                "relay: child {shard} has dimension {} while child {} has {}",
                report.dim, order[0], merged.dim
            )));
        }
        if merged.dim == 0 {
            merged.dim = report.dim;
            merged.bits_per_dimension = report.bits_per_dimension;
        }
        merged.num_vectors += report.num_vectors;
        merged.bm25_docs += report.bm25_docs;
        merged.bm25_building |= report.bm25_building;
        merged.ingest_active |= report.ingest_active;
        merged.exact_vectors_available &= report.exact_vectors_available;
        merged.exact_vectors_mmap &= report.exact_vectors_mmap;
        merged.exact_vector_rows += report.exact_vector_rows;
        merged.live_docs += report.live_docs;
        merged.deleted_docs += report.deleted_docs;
    }
    // The end of the last child's rows relative to the relay's base. The sum of
    // the children's vectors falls short of it when a child before the last has
    // documents that wait for theirs, so it is what tells a parent the range.
    // A relay has no WAL of its own and no live revision, and says so with
    // zeros and `wal_clocked = false`; it never invents a watermark for a
    // subtree.
    merged.document_slots = (last.slot_offset - first.slot_offset) + rows_of(last);
    merged.live_revision = 0;
    merged.wal_generation = 0;
    merged.wal_high_watermark = 0;
    merged.wal_clocked = false;
    Ok(merged)
}

/// A child must report the first child's provider and score identity.
fn same_score_space(
    merged: &HealthResponse,
    report: &HealthResponse,
    shard: usize,
    first: usize,
) -> Result<(), Status> {
    for (name, mine, theirs) in [
        (
            "vector_backend",
            &merged.vector_backend,
            &report.vector_backend,
        ),
        (
            "scoring_fingerprint",
            &merged.scoring_fingerprint,
            &report.scoring_fingerprint,
        ),
        (
            "quality_contract",
            &merged.quality_contract,
            &report.quality_contract,
        ),
    ] {
        if mine != theirs {
            return Err(Status::failed_precondition(format!(
                "relay: child {shard} reports {name} {theirs:?} while child {first} reports \
                 {mine:?}; one relay serves one score space"
            )));
        }
    }
    Ok(())
}

/// The children's layouts as the one shard the root lists: counts
/// summed, the children's segments concatenated with the child index in front of each segment id, the
/// knobs true only when every child has them, one placement code when
/// the children agree and `placement_mixed` when they do not, and a
/// child whose diagnostics are unserved named in `layout`. The root
/// relabels `shard` and `address` with the relay's.
pub fn merge_shard_layouts(
    children: &[String],
    layouts: &[crate::pb::ShardLayoutDiagnostics],
) -> crate::pb::ShardLayoutDiagnostics {
    let mut merged = crate::pb::ShardLayoutDiagnostics {
        layout: format!("relay over {} children", layouts.len()),
        segment_pruning: !layouts.is_empty(),
        floor_sharing: !layouts.is_empty(),
        ..Default::default()
    };
    let mut notes = Vec::new();
    let mut partition: Option<String> = None;
    let mut fingerprint: Option<String> = None;
    let mut placement: Option<(bool, u64)> = None;
    for (child, layout) in layouts.iter().enumerate() {
        let addr = children.get(child).map_or("", String::as_str);
        let served = layout.layout == crate::snapshot_repository::LAYOUT_SEGMENTS
            || layout.layout == crate::node::LAYOUT_MEMORY;
        if !served {
            notes.push(format!(
                "child {child} ({addr}) unserved: {}",
                layout.layout
            ));
        }
        merged.rows = merged.rows.saturating_add(layout.rows);
        merged.live_rows = merged.live_rows.saturating_add(layout.live_rows);
        merged.tombstones = merged.tombstones.saturating_add(layout.tombstones);
        merged.tail_rows = merged.tail_rows.saturating_add(layout.tail_rows);
        merged.catalog_epoch = merged.catalog_epoch.max(layout.catalog_epoch);
        merged.segment_pruning &= layout.segment_pruning;
        merged.floor_sharing &= layout.floor_sharing;
        for segment in &layout.segments {
            let mut segment = segment.clone();
            segment.segment_id = format!("child{child}:{}", segment.segment_id);
            merged.segments.push(segment);
        }
        if served {
            match partition.as_ref() {
                None => partition = Some(layout.partition_key.clone()),
                Some(key) if *key != layout.partition_key => {
                    notes.push(format!(
                        "child {child} ({addr}) partition key {:?} differs from {key:?}",
                        layout.partition_key
                    ));
                }
                _ => {}
            }
            match fingerprint.as_ref() {
                None => fingerprint = Some(layout.scoring_fingerprint.clone()),
                Some(seen) if *seen != layout.scoring_fingerprint => {
                    notes.push(format!(
                        "child {child} ({addr}) scoring fingerprint {} differs from {seen}",
                        layout.scoring_fingerprint
                    ));
                }
                _ => {}
            }
            merged.placement_mixed |= layout.placement_mixed;
            match placement {
                None => placement = Some((layout.has_placement, layout.placement)),
                Some(first) if first != (layout.has_placement, layout.placement) => {
                    merged.placement_mixed = true;
                }
                _ => {}
            }
        }
    }
    merged.partition_key = partition.unwrap_or_default();
    merged.scoring_fingerprint = fingerprint.unwrap_or_default();
    if let Some((has_placement, code)) = placement {
        merged.has_placement = has_placement;
        merged.placement = code;
    }
    if !notes.is_empty() {
        merged.layout = format!("{}; {}", merged.layout, notes.join("; "));
    }
    merged
}

impl RelayService {
    pub(super) async fn handle_health(
        &self,
        request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        let timeout = grpc_timeout(request.metadata());
        let (pinned, frozen) = self.pin();
        let reports = self.children_health(&frozen, timeout).await?;
        let merged = merge_health(&self.collection, frozen.node_addresses(), &reports)?;
        self.still_current(&pinned, "Health")?;
        Ok(Response::new(merged))
    }
}
