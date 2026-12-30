//! The child side of a relayed `Bm25QueryStream`: one outbound leg per
//! child and the reader tasks feeding their answers into one lane.

use std::future::Future;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Status};

use crate::link::NodeLink;
use crate::pb::bm25_query_stream_response::Payload;
use crate::pb::{
    bm25_query_stream_request, Bm25QueryStreamRequest, Bm25QueryStreamResponse, FloorUpdate,
    StopBm25Query,
};

use super::bm25_stream::{Bm25Args, ChildItem};
use super::stream_search::child_error;

/// The relay's outbound leg to each child and the reader task feeding
/// each child's answers into the shared lane. Dropping it stops the
/// readers.
pub(super) struct ChildLegs {
    pub(super) children: Vec<String>,
    pub(super) legs: Vec<Option<mpsc::Sender<Bm25QueryStreamRequest>>>,
    readers: Vec<JoinHandle<()>>,
}

impl Drop for ChildLegs {
    fn drop(&mut self) {
        for reader in &self.readers {
            reader.abort();
        }
    }
}

fn leg_frame(payload: bm25_query_stream_request::Payload) -> Bm25QueryStreamRequest {
    Bm25QueryStreamRequest {
        payload: Some(payload),
    }
}

impl ChildLegs {
    /// One stream per child that is not left out, each started with the parent's
    /// query and that child's claim.
    pub(super) async fn open(
        args: &Bm25Args,
        events: mpsc::Sender<ChildItem>,
    ) -> Result<Self, Status> {
        let children = args.opened.children.clone();
        let until = args.relaying.fanout_deadline();
        let mut legs = Vec::with_capacity(children.len());
        let mut readers = Vec::with_capacity(children.len());
        for (shard, addr) in children.iter().enumerate() {
            if args.opened.left_out[shard] {
                legs.push(None);
                continue;
            }
            let link = args.relaying.node_client(addr)?;
            let (out_tx, out_rx) = mpsc::channel::<Bm25QueryStreamRequest>(8);
            let mut start = args.start.clone();
            let child_req = start.query_mut();
            let claim = args.opened.claims[shard];
            child_req.expected_stats_epoch = claim.epoch;
            child_req.expected_stats_incarnation = claim.incarnation();
            child_req.caller_timeout_ms = Some(args.relaying.fanout_timeout_ms());
            out_tx
                .send(start.into_message())
                .await
                .map_err(|_| Status::internal("relay: child request channel closed at start"))?;
            // The reader alone keeps the time: a deadline on the call would run out
            // beside it and end the call as if the child had cancelled it.
            let request = Request::new(ReceiverStream::new(out_rx));
            let reader = Reader {
                shard,
                addr: addr.clone(),
                until,
                events: events.clone(),
            };
            readers.push(tokio::spawn(reader.read(link, request)));
            legs.push(Some(out_tx));
        }
        Ok(ChildLegs {
            children,
            legs,
            readers,
        })
    }

    /// Legs to these senders, with no reader behind them.
    #[cfg(test)]
    pub(super) fn over(legs: Vec<mpsc::Sender<Bm25QueryStreamRequest>>) -> Self {
        ChildLegs {
            children: (0..legs.len()).map(|n| format!("child {n}")).collect(),
            legs: legs.into_iter().map(Some).collect(),
            readers: Vec::new(),
        }
    }

    /// Tell every child still open to stop, and close their legs.
    pub(super) async fn stop(&mut self) {
        let stops: Vec<_> = self.legs.iter_mut().filter_map(Option::take).collect();
        for leg in stops {
            let _ = leg
                .send(leg_frame(bm25_query_stream_request::Payload::Stop(
                    StopBm25Query {},
                )))
                .await;
        }
    }

    /// Send a floor raise to every child still open, but for the one it came
    /// `from`.
    pub(super) async fn raise(&self, floor: f32, from: Option<usize>) {
        let others = self.legs.iter().enumerate();
        for leg in others.filter_map(|(child, leg)| leg.as_ref().filter(|_| Some(child) != from)) {
            let _ = leg
                .send(leg_frame(bm25_query_stream_request::Payload::FloorUpdate(
                    FloorUpdate { floor },
                )))
                .await;
        }
    }
}

/// Hear what a child that is a relay says at the end of its stream.
fn heard(
    link: &NodeLink,
    message: Bm25QueryStreamResponse,
) -> Result<Bm25QueryStreamResponse, Status> {
    if let Some(Payload::Completion(completion)) = &message.payload {
        link.hear(completion.rows_coming_back)?;
    }
    Ok(message)
}

/// Reads one child's stream into the shared lane.
struct Reader {
    shard: usize,
    addr: String,
    /// When the relay stops waiting for the child.
    until: Instant,
    events: mpsc::Sender<ChildItem>,
}

impl Reader {
    /// What the child answers in time, or an error that names it.
    async fn in_time<T>(
        &self,
        answer: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let late = |_| Status::deadline_exceeded("no answer in time");
        let answer = tokio::time::timeout_at(self.until, answer).await;
        let answer = answer.map_err(late).and_then(|answer| answer);
        answer.map_err(|status| child_error(self.shard, &self.addr, "bm25 stream", status))
    }

    async fn read(
        self,
        mut link: NodeLink,
        request: Request<ReceiverStream<Bm25QueryStreamRequest>>,
    ) {
        let mut stream = match self.in_time(link.bm25_query_stream(request)).await {
            Ok(response) => response.into_inner(),
            Err(status) => {
                let _ = self.events.send((self.shard, Err(status))).await;
                return;
            }
        };
        loop {
            let next = self.in_time(async {
                let message = stream.message().await?;
                message.map(|message| heard(&link, message)).transpose()
            });
            let next = next.await;
            let done = matches!(next, Ok(None) | Err(_));
            if self.events.send((self.shard, next)).await.is_err() || done {
                return;
            }
        }
    }
}
