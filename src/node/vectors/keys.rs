//! The routing key of an `AddVectors` batch: checked against the key that its row
//! came with before the batch changes anything, recorded after.

use crate::node::*;

/// The shard-local row that the next vector lands on.
fn next_row(guard: &ShardState) -> Result<u32, Status> {
    row_id(guard.index.as_ref().map_or(0, VectorIndex::len))
}

fn row_id(row: usize) -> Result<u32, Status> {
    u32::try_from(row)
        .map_err(|_| Status::invalid_argument(format!("local row {row} is past the u32 id space")))
}

/// Refuse a vector whose key is not the one that its document came with. A row is
/// routed by one key, and a split of the shard refuses a log that names two.
pub(super) fn check_batch_key(guard: &ShardState, key: Option<&[u8]>) -> Result<(), Status> {
    let (Some(key), Some(bm25)) = (key, guard.bm25.as_ref()) else {
        return Ok(());
    };
    let row = next_row(guard)?;
    match bm25.routing_key(row) {
        Some(held) if held != key => Err(Status::invalid_argument(format!(
            "row {row} came with the routing key {:?}, and its vector names {:?}; send a \
             vector with the key of its document",
            String::from_utf8_lossy(held),
            String::from_utf8_lossy(key)
        ))),
        _ => Ok(()),
    }
}

/// Record the key of the one vector that a keyed batch has, for a row that has no key
/// from its document. A log of an earlier version can name another key here than the
/// document did; the row keeps the document's then.
pub(super) fn record_batch_key(
    guard: &mut ShardState,
    key: Option<&[u8]>,
    first_row: usize,
) -> Result<(), Status> {
    let Some(key) = key else {
        return Ok(());
    };
    let row = row_id(first_row)?;
    let bm25 = (guard.bm25.as_mut())
        .ok_or_else(|| Status::internal("a keyed vector has no store for its key"))?;
    if bm25.routing_key(row).is_some() {
        return Ok(());
    }
    bm25.set_routing_key(row, key).map_err(|error| {
        Status::internal(format!(
            "recording a row's routing key failed after its vector committed: {error}; \
             refuse further ingest and rebuild this generation"
        ))
    })
}
