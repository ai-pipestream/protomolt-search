//! Whether every shard below the relay holds the rows a clustered vector
//! backend was built from.

use tonic::{Request, Response, Status};

use crate::metrics::Route;
use crate::pb::{CheckBackendRowsRequest, CheckBackendRowsResponse};

use super::fanout::{fan_out, same_requests, shares_only};
use super::health::slot_order;
use super::{grpc_timeout, RelayService};

impl RelayService {
    /// Every child checks the whole record against its own rows; the relay
    /// answers for the one range they hold together.
    pub(super) async fn handle_check_backend_rows(
        &self,
        request: Request<CheckBackendRowsRequest>,
    ) -> Result<Response<CheckBackendRowsResponse>, Status> {
        crate::metrics::timed(Route::CheckBackendRows, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let request = request.into_inner();
            crate::backend_rows::required(request.clone())?;
            let (pinned, frozen, children) = self.pin_children()?;
            let shares: Vec<CheckBackendRowsResponse> = shares_only(
                fan_out(
                    &frozen,
                    &children,
                    same_requests(&request, children.len()),
                    timeout,
                    "backend rows",
                    |mut link, request| async move { link.check_backend_rows(request).await },
                )
                .await?,
            );
            let ranges: Vec<_> = shares.iter().map(|s| Some((s.first_id, s.rows))).collect();
            let order = slot_order(&children, &ranges, false)?;
            self.still_current(&pinned, "CheckBackendRows")?;
            Ok(Response::new(CheckBackendRowsResponse {
                first_id: shares[order[0]].first_id,
                rows: shares.iter().map(|share| share.rows).sum(),
                deleted_rows: shares.iter().map(|share| share.deleted_rows).sum(),
                recorded_first_ids: shares
                    .iter()
                    .flat_map(|share| share.recorded_first_ids.iter().copied())
                    .collect(),
            }))
        })
        .await
    }
}
