//! Whether a shard's rows are those a clustered vector backend was built from.

use crate::node::*;
use crate::pb::{BackendRows, CheckBackendRowsRequest, CheckBackendRowsResponse, SealedRows};
use crate::segments::OpenedSegmentSet;

fn sealed_set(guard: &ShardState) -> Option<&Arc<OpenedSegmentSet>> {
    match guard.bm25.as_ref() {
        Some(Bm25Shard::Segmented(shard)) => Some(shard.snapshot()),
        _ => None,
    }
}

/// The rows the shard has sealed, or `None` while it has sealed none.
pub(super) fn sealed_rows(guard: &ShardState, first_id: u64) -> Result<Option<SealedRows>, Status> {
    let Some(set) = sealed_set(guard) else {
        return Ok(None);
    };
    let sealed = set.sealed_rows().map_err(Status::internal)?;
    Ok(sealed.map(|(rows, sha256)| SealedRows {
        first_id,
        rows,
        sha256: sha256.to_string(),
    }))
}

/// Refuse unless the shard still holds, under the same ids, the rows that
/// `built_from` records of it, and return how many that are; `None` for a
/// shard without a row and without a record, which has none to mistake.
pub(super) fn check_built_from(
    guard: &ShardState,
    first_id: u64,
    built_from: &BackendRows,
) -> Result<Option<u64>, Status> {
    let refused = crate::backend_rows::out_of_date_status;
    let recorded = built_from
        .shards
        .iter()
        .find(|shard| shard.first_id == first_id);
    let Some(recorded) = recorded else {
        if physical_rows(guard) == 0 {
            return Ok(None);
        }
        return Err(refused(format!(
            "it names no rows of the shard whose first id is {first_id}"
        )));
    };
    let held = match sealed_set(guard) {
        Some(set) => set
            .sealed_digest_of(recorded.rows)
            .map_err(Status::internal)?,
        None => None,
    };
    if held != Some(recorded.sha256.as_str()) {
        return Err(refused(format!(
            "the shard whose first id is {first_id} has numbered its rows anew since, as a \
             compaction, a split or a snapshot does"
        )));
    }
    Ok(Some(recorded.rows))
}

impl NodeServiceImpl {
    pub(super) async fn handle_check_backend_rows(
        &self,
        request: Request<CheckBackendRowsRequest>,
    ) -> Result<Response<CheckBackendRowsResponse>, Status> {
        crate::metrics::timed(Route::CheckBackendRows, request, |request| async move {
            let built_from = crate::backend_rows::required(request.into_inner())?;
            let guard = read_shard(&self.state);
            let first_id = self.config.slot_offset;
            let recorded = check_built_from(&guard, first_id, &built_from)?;
            // The ids of rows still in the log are the shard's as well.
            let rows = guard.rows_with_the_log();
            Ok(Response::new(CheckBackendRowsResponse {
                first_id,
                rows,
                deleted_rows: guard.deleted_with_the_log(),
                recorded_first_ids: recorded.map(|_| first_id).into_iter().collect(),
            }))
        })
        .await
    }
}
