//! The streamed BM25 relay: children's candidate batches go up untouched,
//! their cutoff raises go up monotone and across to the other children, the
//! parent's raises and its stop go down, and the relay's completion follows the last child's.
//! When the parent accepts a partial answer, a child that fails is left out: at once
//! while nothing of it was passed on, and otherwise in the stream that the parent
//! opens next, since rows elsewhere may have been pruned by the child's.

use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use super::bm25_legs::ChildLegs;
use super::bm25_progress::{records, Progress};
use super::fanout::Opened;
use super::first_reads::{no_child_answered, tell_parent, SaysWhatItLacks, Terms};
use super::merge_lexical::refuse_unmerged_bm25;
use super::stream_search::sync_map_changes;
use super::{grpc_timeout, RelayService};
use crate::bm25_start::Bm25Start;
use crate::coordinator::CoordinatorServiceImpl;
use crate::metrics::Route;
use crate::pb::node_service_server::NodeService;
use crate::pb::{
    bm25_query_stream_request, bm25_query_stream_response, Bm25QueryStreamRequest,
    Bm25QueryStreamResponse, Bm25StreamCompletion, QueryStage,
};
use crate::read_to_end::ReadToEnd;

type ParentTx = mpsc::Sender<Result<Bm25QueryStreamResponse, Status>>;
pub(super) type ChildItem = (usize, Result<Option<Bm25QueryStreamResponse>, Status>);

/// Everything one relayed `Bm25QueryStream` runs on.
pub(super) struct Bm25Args {
    pub(super) opened: Opened,
    /// The children as this call asks them: how long each may take, and whether
    /// the relay goes on without one.
    pub(super) relaying: CoordinatorServiceImpl,
    pub(super) map_changes: watch::Receiver<u64>,
    pub(super) start: Bm25Start,
    pub(super) inbound: ReadToEnd<Streaming<Bm25QueryStreamRequest>>,
    pub(super) tx: ParentTx,
    pub(super) deadline: Option<Instant>,
}

#[allow(clippy::large_enum_variant)]
enum Bm25Event {
    Child(usize, Result<Option<Bm25QueryStreamResponse>, Status>),
    Parent(Option<Result<Bm25QueryStreamRequest, Status>>),
    Deadline,
    MapMoved(u64),
}

async fn send_up(
    tx: &ParentTx,
    payload: bm25_query_stream_response::Payload,
) -> Result<(), Status> {
    tx.send(Ok(Bm25QueryStreamResponse {
        payload: Some(payload),
    }))
    .await
    .map_err(|_| Status::cancelled("relay: parent response closed"))
}

impl RelayService {
    /// The forwarding loop of one relayed `Bm25QueryStream`.
    async fn relay_bm25_stream(&self, mut args: Bm25Args) -> Result<(), Status> {
        let started = Instant::now();
        sync_map_changes(&mut args.map_changes, &args.opened.pinned);
        let (events_tx, mut events_rx) = mpsc::channel::<ChildItem>(64);
        let mut legs = ChildLegs::open(&args, events_tx).await?;
        let mut progress = Progress::new(args.opened.left_out.clone());
        let outcome = drive(
            &mut args,
            &mut legs,
            &mut progress,
            (&mut events_rx, started),
        )
        .await;
        let completion = match outcome {
            Ok(Some(incomplete)) => incomplete,
            Ok(None) => {
                self.still_current(&args.opened.pinned, "Bm25QueryStream")?;
                let mut whole = args.certify(&legs.children, progress)?;
                args.tell(&mut whole)?;
                whole
            }
            Err(status) => {
                legs.stop().await;
                return Err(super::shards_left::after_a_scan(&args.relaying, status).await);
            }
        };
        drop(legs);
        let completion = Bm25StreamCompletion {
            rows_coming_back: self.told.together(),
            ..completion
        };
        send_up(
            &args.tx,
            bm25_query_stream_response::Payload::Completion(completion),
        )
        .await
    }

    pub(super) async fn handle_bm25_query_stream(
        &self,
        request: Request<Streaming<Bm25QueryStreamRequest>>,
    ) -> Result<Response<<Self as NodeService>::Bm25QueryStreamStream>, Status> {
        crate::metrics::timed_stream(Route::Bm25QueryStream, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let deadline = timeout.map(|d| Instant::now() + d);
            let mut inbound = ReadToEnd::new(request);
            let start = Bm25Start::read(inbound.message().await?)?;
            let req = start.query();
            refuse_unmerged_bm25("Bm25QueryStream", req)?;
            let opened = self.open_for_first_read(
                "Bm25QueryStream",
                None,
                (req.expected_stats_epoch, &req.expected_stats_incarnation),
                &req.left_out,
            )?;
            let relaying = Terms::of_scoring(req, timeout).applied_to(opened.frozen.clone());
            let (tx, rx) = mpsc::channel::<Result<Bm25QueryStreamResponse, Status>>(64);
            let args = Bm25Args {
                opened,
                relaying,
                map_changes: self.inner.map.changes(),
                start,
                inbound,
                tx: tx.clone(),
                deadline,
            };
            let relay = self.clone();
            tokio::spawn(async move {
                let result = tokio::select! {
                    _ = tx.closed() => Err(Status::cancelled("relay: parent response closed")),
                    result = relay.relay_bm25_stream(args) => result,
                };
                if let Err(status) = result {
                    // The parent reads the error or closes its response;
                    // either ends the wait, and no clock drops the error.
                    let _ = tx.send(Err(status)).await;
                }
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        })
        .await
    }
}

impl Bm25Args {
    /// The certificate of a stream whose children are all done or lost.
    fn certify(
        &self,
        children: &[String],
        progress: Progress,
    ) -> Result<Bm25StreamCompletion, Status> {
        if progress.gone.iter().all(|gone| *gone) {
            return Err(no_child_answered(&self.relaying, "Bm25QueryStream"));
        }
        progress.certify(self.start.query(), children)
    }

    /// Say in `completion` which shards stand behind it.
    fn tell(&self, completion: &mut Bm25StreamCompletion) -> Result<(), Status> {
        self.relaying.children_answered(None);
        let allow_partial = self.start.query().allow_partial_results;
        tell_parent(&self.relaying, completion, allow_partial)
    }

    /// End a stream that a child was lost to after something of it was passed on:
    /// the parent learns which, and asks again without it.
    async fn ask_again(
        &self,
        legs: &mut ChildLegs,
        progress: &Progress,
    ) -> Result<Bm25StreamCompletion, Status> {
        legs.stop().await;
        if progress.gone.iter().all(|gone| *gone) {
            return Err(no_child_answered(&self.relaying, "Bm25QueryStream"));
        }
        let mut incomplete = progress.stopped();
        self.tell(&mut incomplete)?;
        Ok(incomplete)
    }
}

/// Run events until every child completed or was lost (`Ok(None)`), the stream
/// ended without that (`Ok(Some(incomplete))`), or something failed.
async fn drive(
    args: &mut Bm25Args,
    legs: &mut ChildLegs,
    progress: &mut Progress,
    (events, started): (&mut mpsc::Receiver<ChildItem>, Instant),
) -> Result<Option<Bm25StreamCompletion>, Status> {
    let mut sleep = args
        .deadline
        .map(|at| Box::pin(tokio::time::sleep_until(at)));
    while progress.remaining > 0 {
        let event = tokio::select! {
            biased;
            _ = async { sleep.as_mut().expect("guarded").await }, if sleep.is_some() => Bm25Event::Deadline,
            moved = args.map_changes.changed(), if progress.map_open => match moved {
                Ok(()) => Bm25Event::MapMoved(*args.map_changes.borrow_and_update()),
                Err(_) => {
                    // The source is gone; the pinned reading stands.
                    progress.map_open = false;
                    continue;
                }
            },
            message = args.inbound.message(), if progress.parent_open => Bm25Event::Parent(message.transpose()),
            event = events.recv() => match event {
                Some((shard, item)) => Bm25Event::Child(shard, item),
                None => return Err(Status::internal("relay: every child reader ended before completion")),
            },
        };
        if let Some(stopped) = on_event(event, args, legs, progress, started).await? {
            return Ok(Some(stopped));
        }
    }
    Ok(None)
}

async fn on_event(
    event: Bm25Event,
    args: &Bm25Args,
    legs: &mut ChildLegs,
    progress: &mut Progress,
    started: Instant,
) -> Result<Option<Bm25StreamCompletion>, Status> {
    use bm25_query_stream_request::Payload as Down;
    match event {
        Bm25Event::Deadline => Err(Status::deadline_exceeded(
            "relay: the parent's deadline passed before every child completed",
        )),
        Bm25Event::MapMoved(revision) if revision == args.opened.pinned.control_revision => {
            Ok(None)
        }
        Bm25Event::MapMoved(revision) => Err(Status::failed_precondition(format!(
            "relay: the shard map moved from revision {} (generation {}) to \
             revision {revision} during Bm25QueryStream; the stream was opened \
             under the older map and is not completed; retry under the current one",
            args.opened.pinned.control_revision, args.opened.pinned.topology_generation
        ))),
        Bm25Event::Parent(Some(Ok(Bm25QueryStreamRequest {
            payload: Some(Down::FloorUpdate(u)),
        }))) => {
            if !u.floor.is_nan() && u.floor > progress.last_down {
                progress.last_down = u.floor;
                legs.raise(u.floor, None).await;
            }
            Ok(None)
        }
        Bm25Event::Parent(Some(Ok(Bm25QueryStreamRequest {
            payload: Some(Down::Stop(_)),
        }))) => {
            // The parent's stop: the children are told, and the relay
            // certifies an incomplete scan without waiting on children
            // that may hold their answer.
            legs.stop().await;
            Ok(Some(progress.stopped()))
        }
        Bm25Event::Parent(Some(Ok(_))) => Ok(None),
        Bm25Event::Parent(Some(Err(_))) | Bm25Event::Parent(None) => {
            // The parent's leg closed: gone, or done sending. The
            // children finish on their own unless the response side is
            // closed too, which `tx.closed()` in the caller turns into a
            // cancel.
            progress.parent_open = false;
            Ok(None)
        }
        // A connection that breaks after the last message takes nothing back.
        Bm25Event::Child(shard, Err(_)) if progress.completions[shard].is_some() => Ok(None),
        Bm25Event::Child(shard, Err(status)) => {
            let stage = QueryStage::Lexical;
            if !(args.relaying).lose_shard(shard, stage, &status, started.elapsed()) {
                return Err(status);
            }
            legs.legs[shard] = None;
            match progress.lose(shard) {
                true => Ok(None),
                false => args.ask_again(legs, progress).await.map(Some),
            }
        }
        Bm25Event::Child(shard, Ok(None)) => {
            if progress.completions[shard].is_none() {
                return Err(Status::data_loss(format!(
                    "relay child {shard} ({}): BM25 stream ended without a completion \
                     certificate",
                    legs.children[shard]
                )));
            }
            Ok(None)
        }
        Bm25Event::Child(shard, Ok(Some(message))) => {
            match on_child(&args.tx, legs, progress, shard, message).await? {
                Some(completion) => on_completion(args, legs, progress, shard, completion).await,
                None => Ok(None),
            }
        }
    }
}

/// A child is done. One that is a relay may have lost a node below it; when it says
/// that it cannot certify the rest, the parent has to ask again without that node.
async fn on_completion(
    args: &Bm25Args,
    legs: &mut ChildLegs,
    progress: &mut Progress,
    shard: usize,
    mut completion: Bm25StreamCompletion,
) -> Result<Option<Bm25StreamCompletion>, Status> {
    let (coverage, issues) = completion.take_told();
    let news = !args.relaying.lost_below(shard, &issues);
    args.relaying.first_read_told(shard, coverage, issues)?;
    legs.legs[shard] = None;
    if news && !completion.certified() {
        return args.ask_again(legs, progress).await.map(Some);
    }
    progress.accept(shard, &legs.children[shard], completion)?;
    Ok(None)
}

/// Take in one message of a child; its completion is handed back.
async fn on_child(
    tx: &ParentTx,
    legs: &mut ChildLegs,
    progress: &mut Progress,
    shard: usize,
    message: Bm25QueryStreamResponse,
) -> Result<Option<Bm25StreamCompletion>, Status> {
    use bm25_query_stream_response::Payload as Up;
    let addr = legs.children[shard].clone();
    if progress.completions[shard].is_some() {
        return Err(Status::internal(format!(
            "relay child {shard} ({addr}): message after its completion"
        )));
    }
    match message.payload {
        Some(Up::CandidateBatch(batch)) => {
            progress.forwarded += records(shard, &addr, &batch.candidates)?;
            progress.passed_on(shard);
            send_up(tx, Up::CandidateBatch(batch)).await?;
            Ok(None)
        }
        Some(Up::FloorUpdate(u)) => {
            if !u.floor.is_nan() && u.floor > progress.last_up {
                progress.last_up = u.floor;
                progress.passed_on(shard);
                send_up(tx, Up::FloorUpdate(u)).await?;
            }
            // The parent does not send a relay's own floors back to it, so
            // its other children learn of them here.
            if !u.floor.is_nan() && u.floor > progress.last_down {
                progress.last_down = u.floor;
                progress.passed_on(shard);
                legs.raise(u.floor, Some(shard)).await;
            }
            Ok(None)
        }
        Some(Up::Completion(completion)) => Ok(Some(completion)),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::bm25_query_stream_request::Payload as Down;
    use super::bm25_query_stream_response::Payload as Up;
    use super::*;
    use crate::pb::FloorUpdate;

    fn floor(floor: f32) -> FloorUpdate {
        FloorUpdate { floor }
    }

    /// What a child is told, `None` when nothing waits for it.
    fn told(child: &mut mpsc::Receiver<Bm25QueryStreamRequest>) -> Option<f32> {
        match child.try_recv().ok()?.payload.unwrap() {
            Down::FloorUpdate(update) => Some(update.floor),
            other => panic!("not a floor: {other:?}"),
        }
    }

    /// The parent does not send a relay's own floor back to it, so one
    /// child's floor reaches the others here, and only when it is higher
    /// than what they were told last.
    #[tokio::test]
    async fn a_childs_floor_goes_up_and_across_but_not_back() {
        let (tx, mut parent) = mpsc::channel(8);
        let (first_tx, mut first) = mpsc::channel(8);
        let (second_tx, mut second) = mpsc::channel(8);
        let mut legs = ChildLegs::over(vec![first_tx, second_tx]);
        let mut progress = Progress::new(vec![false; 2]);
        let raise = |value| Bm25QueryStreamResponse {
            payload: Some(Up::FloorUpdate(floor(value))),
        };
        on_child(&tx, &mut legs, &mut progress, 0, raise(1.0))
            .await
            .unwrap();
        let up = parent.try_recv().unwrap().unwrap();
        assert_eq!(up.payload, Some(Up::FloorUpdate(floor(1.0))));
        assert_eq!((told(&mut first), told(&mut second)), (None, Some(1.0)));

        for not_higher in [0.5, 1.0, f32::NAN] {
            on_child(&tx, &mut legs, &mut progress, 1, raise(not_higher))
                .await
                .unwrap();
            assert!(parent.try_recv().is_err());
            assert_eq!((told(&mut first), told(&mut second)), (None, None));
        }
        on_child(&tx, &mut legs, &mut progress, 1, raise(2.0))
            .await
            .unwrap();
        assert_eq!((told(&mut first), told(&mut second)), (Some(2.0), None));
    }
}
