//! A part of a routed write that goes out again when its connection is lost.

use std::sync::Arc;

use tonic::Status;

use crate::link::NodeLink;
use crate::pb::{IngestMappedRequest, IngestMappedResponse, ShardIdentity};
#[cfg(feature = "net")]
use crate::write_calls::Tries;

/// Send `batch` to its `shard`. If the answer is lost with the connection, the batch goes out
/// once more, over a new one, and the shard goes on behind the rows that it has.
pub(super) async fn ingest(
    client: &mut NodeLink,
    shard: &ShardIdentity,
    batch: Vec<IngestMappedRequest>,
) -> Result<IngestMappedResponse, Status> {
    let batch: Arc<[_]> = batch.into();
    let stream = || {
        let batch = Arc::clone(&batch);
        let rows = (0..batch.len()).map(move |at| IngestMappedRequest::clone(&batch[at]));
        crate::shard_name::meant_for(shard, tokio_stream::iter(rows))
    };
    #[cfg(not(feature = "net"))]
    let answer = client.ingest_mapped(stream()).await;
    #[cfg(feature = "net")]
    let answer = {
        let tries = Tries::default();
        let a_try = || {
            let mut request = stream();
            request.extensions_mut().insert(tries.clone());
            request
        };
        match client.ingest_mapped(a_try()).await {
            Err(lost) if tries.can_repeat() && is_lost(&lost) => {
                let again = client.ingest_mapped(a_try()).await;
                again.map_err(|again| {
                    // The rows of the first try can be stored, so the code of the second, which
                    // can say that nothing is, does not hold for both.
                    let why = format!("{}; sent again: {}", lost.message(), again.message());
                    Status::new(lost.code(), why)
                })
            }
            answer => answer,
        }
    };
    answer.map(tonic::Response::into_inner)
}

/// Whether a connection that the call was on ended without its answer. What a node answers has
/// no source, and where no connection came up, no node has a row of it.
#[cfg(feature = "net")]
fn is_lost(status: &Status) -> bool {
    let mut causes =
        std::iter::successors(std::error::Error::source(status), |&error| error.source());
    causes.next().is_some_and(|first| {
        std::iter::once(first)
            .chain(causes)
            .all(|error| !error.is::<tonic::ConnectError>())
    })
}
