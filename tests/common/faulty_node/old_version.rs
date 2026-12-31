//! A node of a version that predates `StreamWidenOffer.first_depth`: it
//! refuses a `StreamSearch` whose offer to widen together comes with floor
//! pruning, in the words such a node uses, and serves every other call.

use http_body_util::BodyExt;
use tokio::sync::mpsc;
use tonic::body::Body;
use tonic::codegen::{http, Service};
use tonic::Status;

use super::answers::opening_start;
use super::{Fault, Faults, Faulty};

/// What a node that predates a first depth says of one.
pub const OLD_VERSION_REFUSAL: &str = "widen_together is not served with floor pruning";

impl Faults {
    /// Serve calls as a node that predates a first depth would.
    pub fn old_version(&self) {
        let mut plan = self.plan();
        plan.by_rpc.insert("StreamSearch", Fault::OldVersion);
    }
}

type Answer<S> = Result<http::Response<Body>, <S as Service<http::Request<Body>>>::Error>;

/// Read the `Start` of `request` and refuse it as an older node would, or
/// pass the call on whole to the node behind `faulty`.
pub(super) async fn answer<S>(faulty: Faulty<S>, request: http::Request<Body>) -> Answer<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    let (parts, mut body) = request.into_parts();
    let Some(Ok(first)) = body.frame().await else {
        let refused = Status::cancelled("the call ended before its Start");
        return Ok(refused.into_http());
    };
    let start = first.data_ref().map(|data| opening_start(data));
    let offer = start.and_then(|start| start.widen_together);
    if offer.is_some_and(|offer| offer.first_depth.is_some()) {
        return Ok(Status::invalid_argument(OLD_VERSION_REFUSAL).into_http());
    }
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        if tx.send(Ok(first)).await.is_err() {
            return;
        }
        while let Some(frame) = body.frame().await {
            if tx.send(frame).await.is_err() {
                return;
            }
        }
    });
    let frames = tokio_stream::wrappers::ReceiverStream::new(rx);
    let body = Body::new(http_body_util::StreamBody::new(frames));
    faulty.pass(http::Request::from_parts(parts, body)).await
}
