//! A `StreamSearch` answer that goes wrong once the node has paused its
//! scan to widen it together with the other shards.

use std::future::Future;

use http_body_util::BodyExt;
use pipestream_search::pb::stream_search_response::Payload;
use pipestream_search::pb::StreamSearchResponse;
use prost::Message;
use tokio::sync::mpsc;
use tonic::body::Body;
use tonic::codegen::http;
use tonic::{Code, Status};

use super::answers::failed_trailers;
use super::{Change, Fault, Faults};

/// The message of a call failed by [`AfterPause::Fail`].
pub const FAILED_AFTER_PAUSE: &str = "failed-after-its-pause-by-the-test";

type Frames = mpsc::Sender<Result<http_body::Frame<bytes::Bytes>, Status>>;

/// What a node does right after it says its scan is paused.
#[derive(Clone, Copy)]
pub(super) enum AfterPause {
    /// Fail the call with this code.
    Fail(Code),
    /// Send its last batch of rows again, untold, and then nothing more.
    RowsAgain,
    /// Send nothing more, and hold the call open.
    Silent,
    /// Hold the pause back until the change [`Faults::change_at_pause`]
    /// asked for has run, then pass every answer on.
    Change,
}

impl Faults {
    /// Pass every `StreamSearch` answer on until the node pauses its scan,
    /// then send nothing more with the call still open, until
    /// [`Faults::heal`]: a node that hangs while it waits for the bar.
    pub fn pause_then_go_silent(&self) {
        let fault = Fault::AfterPause(AfterPause::Silent);
        self.plan().by_rpc.insert("StreamSearch", fault);
    }

    /// Run `change` to its end once a `StreamSearch` scan pauses and before
    /// the caller hears of the pause; every answer passes on whole.
    pub fn change_at_pause(&self, change: impl Future<Output = ()> + Send + 'static) {
        let mut plan = self.plan();
        plan.change = Some(Change {
            rpc: Some("StreamSearch"),
            calls: usize::MAX,
            work: Box::pin(change),
        });
        let fault = Fault::AfterPause(AfterPause::Change);
        plan.by_rpc.insert("StreamSearch", fault);
    }

    async fn change_now(&self) {
        let change = self.plan().change.take();
        if let Some(change) = change {
            change.work.await;
        }
    }
}

impl AfterPause {
    async fn follow(self, tx: &Frames, last_batch: Option<bytes::Bytes>) {
        match self {
            AfterPause::Fail(code) => {
                let _ = tx.send(Ok(failed_trailers(code, FAILED_AFTER_PAUSE))).await;
            }
            AfterPause::Change => unreachable!("a change passes the answer on"),
            AfterPause::Silent => tx.closed().await,
            AfterPause::RowsAgain => {
                if let Some(batch) = last_batch {
                    let _ = tx.send(Ok(http_body::Frame::data(batch))).await;
                }
                // Holds the call open until the caller drops it.
                tx.closed().await;
            }
        }
    }
}

/// `answer`, a `StreamSearch` answer, passed on whole until its scan pauses,
/// and then `then`. An answer that never pauses passes unchanged. Messages
/// are forwarded whole however the node's frames split them.
pub(super) fn after_pause(
    answer: http::Response<Body>,
    then: AfterPause,
    faults: Faults,
) -> http::Response<Body> {
    answer.map(|mut body| {
        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            let mut pending = bytes::BytesMut::new();
            let mut last_batch = None;
            while let Some(frame) = body.frame().await {
                let data = match frame.map(http_body::Frame::into_data) {
                    Ok(Ok(data)) => data,
                    Ok(Err(trailers)) => {
                        let _ = tx.send(Ok(trailers)).await;
                        return;
                    }
                    Err(error) => {
                        let _ = tx.send(Err(error)).await;
                        return;
                    }
                };
                pending.extend_from_slice(&data);
                while let Some(prefix) = pending.get(1..5) {
                    let len = u32::from_be_bytes(prefix.try_into().expect("4 bytes")) as usize;
                    if pending.len() < 5 + len {
                        break;
                    }
                    let message = pending.split_to(5 + len).freeze();
                    let payload = StreamSearchResponse::decode(&message[5..])
                        .ok()
                        .and_then(|answer| answer.payload);
                    let paused = matches!(payload, Some(Payload::Unsettled(_)));
                    let changes = matches!(then, AfterPause::Change);
                    if paused && changes {
                        faults.change_now().await;
                    }
                    let frame = http_body::Frame::data(message.clone());
                    if tx.send(Ok(frame)).await.is_err() {
                        return;
                    }
                    if matches!(payload, Some(Payload::Batch(_))) {
                        last_batch = Some(message);
                    } else if paused && !changes {
                        return then.follow(&tx, last_batch).await;
                    }
                }
            }
        });
        let frames = tokio_stream::wrappers::ReceiverStream::new(rx);
        Body::new(http_body_util::StreamBody::new(frames))
    })
}
