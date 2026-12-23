//! Mapping of `turbo-client` errors onto gRPC statuses, and the eviction of
//! a pooled channel when a remote status says the connection is unhealthy.

use tonic::Status;

#[cfg(feature = "net")]
use super::pool::evict_unhealthy_turbo_channel;

pub(super) fn client_err_to_status(err: turbo_client::ClientError) -> Status {
    match err {
        turbo_client::ClientError::InvalidArgument(m) => Status::invalid_argument(m),
        turbo_client::ClientError::FailedPrecondition(m) => Status::failed_precondition(m),
        turbo_client::ClientError::NotFound(m) => Status::not_found(m),
        turbo_client::ClientError::PermissionDenied(m) => Status::permission_denied(m),
        turbo_client::ClientError::DeadlineExceeded(m) => Status::deadline_exceeded(m),
        turbo_client::ClientError::Unauthenticated(m) => Status::unauthenticated(m),
        turbo_client::ClientError::Unavailable(m) => Status::unavailable(m),
        turbo_client::ClientError::Internal(m) => Status::internal(m),
    }
}

#[cfg(feature = "net")]
pub(crate) fn inspect_remote_status(addr: &str, status: Status) -> Status {
    if matches!(
        status.code(),
        tonic::Code::Unavailable | tonic::Code::Unknown | tonic::Code::DeadlineExceeded
    ) {
        evict_unhealthy_turbo_channel(addr);
    }
    status
}

#[cfg(feature = "net")]
pub(super) fn inspect_remote_client_err(addr: &str, err: turbo_client::ClientError) -> Status {
    let status = client_err_to_status(err);
    inspect_remote_status(addr, status)
}

#[cfg(feature = "net")]
pub(crate) fn remote_client_err_to_status(
    client: &turbo_client::RemoteClient,
    err: turbo_client::ClientError,
) -> Status {
    inspect_remote_client_err(&client.config().endpoint, err)
}

/// The status for an analysis library error, by what caused it. Only an
/// input over an annotator's size limit, or source text too long for its
/// offsets, is the caller's: INVALID_ARGUMENT. Every other kind, an
/// annotator's failure or a panic the library contained among them, is a
/// defect on the server side: INTERNAL, so the caller neither gets the
/// blame nor stops retrying elsewhere.
pub(crate) fn analysis_error_status(context: &str, err: &turbo_analysis::Error) -> Status {
    use turbo_analysis::Error as E;
    match err {
        E::OverLimit { .. } | E::Source(_) => Status::invalid_argument(format!("{context}: {err}")),
        _ => Status::internal(format!("{context}: {err}")),
    }
}

#[cfg(not(feature = "net"))]
pub(super) fn sidecar_needs_net(addr: &str) -> Status {
    Status::failed_precondition(format!(
        "analysis service {addr:?} is unreachable from this build: the `net` feature is off, so \
         nothing dials; use --analysis-addr=native or --analysis-addr=turbo"
    ))
}
