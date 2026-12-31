//! The `Start` each `StreamSearch` call a faulty node took opened with.

use pipestream_search::pb::StartStreamSearch;
use tonic::body::Body;
use tonic::codegen::http;

use super::answers::opening_start;
use super::Faults;

impl Faults {
    /// The `Start` each `StreamSearch` call opened with, in the order they
    /// arrived.
    pub fn starts(&self) -> Vec<StartStreamSearch> {
        self.plan().starts.clone()
    }

    /// `request` with its first message read for the `Start` it opens with,
    /// which is recorded as the node takes the message.
    pub(super) fn watch_start(&self, request: http::Request<Body>) -> http::Request<Body> {
        use http_body_util::BodyExt;
        let faults = self.clone();
        let mut first = true;
        request.map(|body| {
            Body::new(body.map_frame(move |frame| {
                if let Some(data) = frame.data_ref().filter(|_| first) {
                    first = false;
                    let start = opening_start(data);
                    faults.plan().starts.push(start);
                }
                frame
            }))
        })
    }
}
