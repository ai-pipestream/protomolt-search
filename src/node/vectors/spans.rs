//! Source spans of an `AddVectors` batch: checked against the rows'
//! stored text before the batch mutates anything, recorded after.

use crate::node::*;
use crate::pb::OffsetSpan;

/// Check a batch's spans before it commits. A batch without spans passes
/// (spans are not yet required). With spans, there must be one per
/// vector, the shard must store documents, and each span must be a
/// non-empty character range of the stored text of the row its vector
/// lands on: local rows `first_row..first_row + count`.
pub(super) fn check_batch_spans(
    guard: &ShardState,
    spans: &[OffsetSpan],
    first_row: usize,
    count: usize,
) -> Result<(), Status> {
    if spans.is_empty() {
        return Ok(());
    }
    if spans.len() != count {
        return Err(Status::invalid_argument(format!(
            "the batch has {count} vectors but {} source spans; send one span per vector",
            spans.len()
        )));
    }
    let Some(bm25) = guard.bm25.as_ref() else {
        return Err(Status::invalid_argument(
            "this shard stores no documents, so its vectors have no text to span; \
             send the batch without source spans",
        ));
    };
    let index = bm25.as_index();
    for (i, span) in spans.iter().enumerate() {
        let row = row_id(first_row + i)?;
        let text = index.text(row);
        crate::postings::check_vector_span(
            &guard.vector_field,
            row,
            text.as_deref(),
            (span.start, span.end),
        )
        .map_err(Status::invalid_argument)?;
    }
    Ok(())
}

/// Record a committed batch's spans, which [`check_batch_spans`] passed.
pub(super) fn record_batch_spans(
    guard: &mut ShardState,
    spans: &[OffsetSpan],
    first_row: usize,
) -> Result<(), Status> {
    if spans.is_empty() {
        return Ok(());
    }
    let field = guard.vector_field.clone();
    let bm25 = guard
        .bm25
        .as_mut()
        .ok_or_else(|| Status::internal("checked spans lost their document store"))?;
    for (i, span) in spans.iter().enumerate() {
        let row = row_id(first_row + i)?;
        bm25.set_vector_span(&field, row, (span.start, span.end))
            .map_err(|e| {
                Status::internal(format!(
                    "recording a checked source span failed after the vectors committed: {e}; \
                     refuse further ingest and rebuild this generation"
                ))
            })?;
    }
    Ok(())
}

fn row_id(row: usize) -> Result<u32, Status> {
    u32::try_from(row)
        .map_err(|_| Status::invalid_argument(format!("local row {row} is past the u32 id space")))
}
