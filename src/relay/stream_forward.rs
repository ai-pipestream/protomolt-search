//! The forwarding loop of one relayed `StreamSearch`: children's batches
//! go up untouched, the parent's floor and cancel go down, and the
//! relay's summary follows the last child's.

use std::pin::Pin;
use std::sync::atomic::Ordering;

use tokio::sync::watch;
use tokio::time::Sleep;
use tonic::Status;

#[cfg(test)]
use crate::coordinator::open_hooks;
use crate::coordinator::{
    closed_after_summary, Inbound, RequestFilters, ShardVectorRowProbe, StreamFanout, StreamOpen,
};
use crate::pb::{
    stream_search_response, QueryStatus, StreamSearchResponse, StreamSearchSummary, StreamWidenBar,
};
use crate::placement::ShardMask;

use super::stream_search::{await_vector_rows, sync_map_changes};
use super::stream_state::{send_summary, ForwardState, StreamArgs};
use super::stream_widen::{stand, BarLane};

enum StreamEvent {
    Child(Inbound),
    Failed(Status),
    Floor(f32),
    Cancel,
    Deadline,
    /// The relay's own shard timeout passed with children still scanning.
    ChildTimeout,
    /// The parent's bar for the paused children, or that none will come.
    Bar(Option<StreamWidenBar>),
    MapMoved(u64),
}

/// What the loop does after an event.
enum Step {
    Continue,
    /// The stream is over and already answered (cancelled, or the
    /// parent is gone); the relay returns `Ok`.
    Stop,
}

/// The loop's lanes: the parent's floor, the map, the parent's deadline,
/// and the relay's shard timeout on its children.
pub(super) struct Lanes {
    floor_rx: watch::Receiver<f32>,
    floor_open: bool,
    map_open: bool,
    last_floor: f32,
    pub(super) sleep: Option<Pin<Box<Sleep>>>,
    child_timeout: Option<Pin<Box<Sleep>>>,
    bar: BarLane,
}

/// How many children the stream asks, once what it asks of them is valid.
fn children(args: &StreamArgs) -> Result<usize, Status> {
    let n = args.coordinator.node_addresses().len();
    if n == 0 {
        return Err(Status::failed_precondition(
            "relay: a relay coordinator has no children",
        ));
    }
    if let Some(limits) = args.start.identity_limits.as_ref() {
        crate::query_identity::validate_limits(limits)?;
    }
    Ok(n)
}

/// One relayed `StreamSearch`, end to end.
pub(super) async fn relay_stream(
    mut args: StreamArgs,
    probe: &mut ShardVectorRowProbe,
) -> Result<(), Status> {
    sync_map_changes(&mut args.map_changes, &args.pinned);
    let n = children(&args)?;
    let mut map_open = true;
    let probed = std::time::Instant::now();
    if let Some(end_reason) = await_vector_rows(
        probe,
        &args.pinned,
        &mut args.map_changes,
        &mut map_open,
        Some(&args.signals),
        "StreamSearch",
    )
    .await?
    {
        send_summary(&args.tx, discovery_summary(&args.filters, end_reason)).await;
        return Ok(());
    }
    args.coordinator
        .settle_silent_shards(probe, probed.elapsed())?;
    // One reading of `shard_pruning` seeds both the children opened and
    // the summaries awaited.
    #[cfg(test)]
    open_hooks::reach(&args.start.request_id, open_hooks::Point::BeforeMask);
    let mask = args
        .coordinator
        .vector_scan_mask(args.filters.tree.as_ref());
    #[cfg(test)]
    open_hooks::reach(&args.start.request_id, open_hooks::Point::AfterMask);
    let mut fanout = open_fanout(&args, mask.as_ref())?;
    let mut state = ForwardState::new(&args, mask.as_ref(), n);
    let children_until = args.coordinator.fanout_deadline();
    let mut lanes = Lanes {
        floor_rx: args.signals.floor.subscribe(),
        floor_open: true,
        map_open,
        last_floor: args.start.initial_floor.unwrap_or(f32::NEG_INFINITY),
        sleep: args
            .deadline
            .map(|at| Box::pin(tokio::time::sleep_until(at))),
        child_timeout: Some(Box::pin(tokio::time::sleep_until(children_until))),
        bar: BarLane::new(args.bar.take(), children_until),
    };
    while state.remaining > 0 {
        let event = next_event(&mut lanes, &mut args, &mut fanout).await;
        match on_event(event, &mut lanes, &args, &mut state, &mut fanout).await? {
            Step::Continue => {}
            Step::Stop => return Ok(()),
        }
        if let Err(status) = lanes.bar.ask(&args, &state).await {
            return fanout.cancel_with(status).await;
        }
    }
    let summary = state.finished(&args.coordinator)?;
    match args.start.identity_limits {
        Some(limits) => {
            let run = super::stream_identity::IdentityRun {
                state: &mut state,
                fanout: &mut fanout,
                sleep: &mut lanes.sleep,
                limits,
            };
            run.finish(&mut args, summary).await
        }
        None => {
            send_summary(&args.tx, summary).await;
            Ok(())
        }
    }
}

/// The summary a stream answers when capability discovery ended it
/// before any child was opened.
fn discovery_summary(
    filters: &RequestFilters,
    end_reason: crate::pb::StreamEndReason,
) -> StreamSearchSummary {
    StreamSearchSummary {
        status: QueryStatus::Warn as i32,
        geo_columns_known: vec![false; filters.geo.len()],
        filter_columns_known: vec![
            false;
            filters.tree.as_ref().map_or(0, crate::filter::leaf_count)
        ],
        end_reason: end_reason as i32,
        ..Default::default()
    }
}

fn open_fanout(args: &StreamArgs, mask: Option<&ShardMask>) -> Result<StreamFanout, Status> {
    let start = &args.start;
    let open = StreamOpen::new(
        &start.request_id,
        &start.vector,
        start.initial_floor,
        start.candidate_depth,
        start.collapse_parents,
        &args.filters,
        start.identity_limits,
    )?
    .keeping(start.keep_rows, start.keep_parents)
    .with_widen_together(start.widen_together);
    let open = if start.inline_identities {
        open.with_inline_identities()
    } else {
        open
    };
    args.coordinator.open_stream_context(open, mask)
}

/// The next thing the loop reacts to, in priority order: the parent's
/// cancel, the deadline, a map move, a floor raise, a child, the relay's
/// shard timeout on its children. A child's message that is already here
/// counts before the timeout does.
async fn next_event(
    lanes: &mut Lanes,
    args: &mut StreamArgs,
    fanout: &mut StreamFanout,
) -> StreamEvent {
    let signals = &args.signals;
    loop {
        return tokio::select! {
            biased;
            _ = signals.cancel.notified(), if !signals.cancelled.load(Ordering::Acquire) => StreamEvent::Cancel,
            _ = async { true }, if signals.cancelled.load(Ordering::Acquire) => StreamEvent::Cancel,

            _ = async { lanes.sleep.as_mut().expect("guarded").await }, if lanes.sleep.is_some() => StreamEvent::Deadline,
            moved = args.map_changes.changed(), if lanes.map_open => match moved {
                Ok(()) => StreamEvent::MapMoved(*args.map_changes.borrow_and_update()),
                Err(_) => {
                    // The source is gone with its authority; nothing
                    // will move again, and the pinned reading stands.
                    lanes.map_open = false;
                    continue;
                }
            },
            changed = lanes.floor_rx.changed(), if lanes.floor_open => match changed {
                Ok(()) => StreamEvent::Floor(*lanes.floor_rx.borrow_and_update()),
                Err(_) => {
                    lanes.floor_open = false;
                    continue;
                }
            },
            bar = lanes.bar.bar(), if lanes.bar.waits() => StreamEvent::Bar(bar),
            inbound = fanout.next_inbound() => match inbound {
                Ok(inbound) => StreamEvent::Child(inbound),
                Err(status) => StreamEvent::Failed(status),
            },
            _ = async { lanes.child_timeout.as_mut().expect("guarded").await }, if lanes.child_timeout.is_some() => {
                lanes.child_timeout = None;
                StreamEvent::ChildTimeout
            }
        };
    }
}

async fn on_event(
    event: StreamEvent,
    lanes: &mut Lanes,
    args: &StreamArgs,
    state: &mut ForwardState,
    fanout: &mut StreamFanout,
) -> Result<Step, Status> {
    match event {
        StreamEvent::Cancel => {
            fanout.cancel().await;
            send_summary(&args.tx, state.abandoned()).await;
            Ok(Step::Stop)
        }
        StreamEvent::Deadline => {
            fanout
                .cancel_with(Status::deadline_exceeded(
                    "relay: the parent's deadline passed before every child completed",
                ))
                .await
        }
        StreamEvent::MapMoved(revision) if revision == args.pinned.control_revision => {
            Ok(Step::Continue)
        }
        StreamEvent::MapMoved(revision) => {
            let pinned = &args.pinned;
            fanout
                .cancel_with(Status::failed_precondition(format!(
                    "relay: the shard map moved from revision {} (generation {}) to \
                     revision {revision} during StreamSearch; the stream was opened under \
                     the older map and is not completed; retry under the current one",
                    pinned.control_revision, pinned.topology_generation
                )))
                .await
        }
        StreamEvent::Floor(floor) => {
            if floor > lanes.last_floor {
                lanes.last_floor = floor;
                args.coordinator.push_stream_floor(fanout, floor);
            }
            Ok(Step::Continue)
        }
        StreamEvent::Failed(status) => fanout.cancel_with(status).await,
        StreamEvent::Bar(bar) => match lanes.bar.answer(bar, args, state, fanout).await {
            Ok(()) => Ok(Step::Continue),
            Err(status) => fanout.cancel_with(status).await,
        },
        StreamEvent::ChildTimeout => {
            let paused = state.together.shards();
            if let Err(status) = stand(args, state, fanout, paused) {
                return fanout.cancel_with(status).await;
            }
            let scanning: Vec<usize> = (0..state.summaries.len())
                .filter(|shard| state.summaries[*shard].is_none())
                .collect();
            for shard in scanning {
                let error = Status::deadline_exceeded("vector stream exceeded the shard timeout");
                if let Err(status) = child_failed(args, state, fanout, shard, error) {
                    return fanout.cancel_with(status).await;
                }
            }
            Ok(Step::Continue)
        }
        StreamEvent::Child(inbound) => match on_child(args, state, fanout, inbound).await {
            Ok(step) => Ok(step),
            Err(status) => fanout.cancel_with(status).await,
        },
    }
}

/// One delivery of the children's merged lane. Whatever a child the relay
/// went on without still had queued is ignored.
async fn on_child(
    args: &StreamArgs,
    state: &mut ForwardState,
    fanout: &mut StreamFanout,
    inbound: Inbound,
) -> Result<Step, Status> {
    match inbound {
        Inbound::Message(shard, _) | Inbound::Closed(shard) | Inbound::Failed(shard, _)
            if state.left_out[shard] || state.together.stood(shard) =>
        {
            Ok(Step::Continue)
        }
        // A child that paused has given an answer, which stands when it
        // cannot go on from there.
        Inbound::Closed(shard) if state.together.is_paused(shard) => {
            stand(args, state, fanout, vec![shard]).map(|()| Step::Continue)
        }
        Inbound::Failed(shard, error) if state.together.is_paused(shard) => {
            fanout.did_without(shard, &error);
            stand(args, state, fanout, vec![shard]).map(|()| Step::Continue)
        }
        // A child that certified its scan and is asked nothing more has
        // given its whole answer: its stream going away after that
        // changes nothing.
        Inbound::Failed(shard, error)
            if !state.identity
                && state.summaries[shard].is_some()
                && crate::query_status::went_away(&error) =>
        {
            Ok(Step::Continue)
        }
        Inbound::Message(shard, message) => {
            on_child_message(args, state, fanout, shard, *message).await
        }
        Inbound::Closed(shard) => {
            closed_after_summary(shard, &state.terminal).map(|()| Step::Continue)
        }
        Inbound::Failed(shard, error) => {
            child_failed(args, state, fanout, shard, error).map(|()| Step::Continue)
        }
    }
}

/// A child failed or timed out: the relay goes on without it when it may,
/// and otherwise fails the stream with the code the child's failure counts
/// under, so the parent can tell a child that is away from an answer that
/// is wrong.
fn child_failed(
    args: &StreamArgs,
    state: &mut ForwardState,
    fanout: &mut StreamFanout,
    shard: usize,
    error: Status,
) -> Result<(), Status> {
    if !state.leave_out(&args.coordinator, shard, &error) {
        return Err(Status::with_metadata(
            crate::query_status::shard_code(&error),
            format!("relay: child {shard} failed: {}", error.message()),
            error.metadata().clone(),
        ));
    }
    fanout.leave_out(shard);
    Ok(())
}

/// One child's message: a batch forwarded untouched, a terminal
/// summary checked and summed. An error cancels every child.
async fn on_child_message(
    args: &StreamArgs,
    state: &mut ForwardState,
    fanout: &mut StreamFanout,
    shard: usize,
    message: StreamSearchResponse,
) -> Result<Step, Status> {
    if state.summaries[shard].is_some() {
        return Err(Status::internal(
            "relay: child message after scan certificate",
        ));
    }
    let payload = match message.payload {
        Some(stream_search_response::Payload::IdentityReady(ready)) if state.identity => Some(
            stream_search_response::Payload::Summary(state.accept_ready(shard, ready)?),
        ),
        Some(stream_search_response::Payload::Summary(_)) if state.identity => {
            return Err(Status::failed_precondition(
                "relay: child lacks snapshot-bound identity support",
            ));
        }
        payload => payload,
    };
    match payload {
        Some(stream_search_response::Payload::Batch(batch)) => {
            state.together.check_rows(shard)?;
            state.forwarded[shard] += (batch.hits.len() / state.stride) as u64;
            forward_batch(args, state.stride, fanout, shard, batch).await
        }
        Some(stream_search_response::Payload::Unsettled(unsettled)) => {
            state.pause_child(&args.coordinator, shard, unsettled)?;
            Ok(Step::Continue)
        }
        Some(stream_search_response::Payload::Summary(summary)) => {
            state.finish_child(&args.coordinator, shard, summary)?;
            if !state.identity {
                fanout.mark_completed(shard);
            }
            Ok(Step::Continue)
        }
        _ => Err(Status::internal("relay: unexpected identity message")),
    }
}

async fn forward_batch(
    args: &StreamArgs,
    stride: usize,
    fanout: &mut StreamFanout,
    shard: usize,
    batch: crate::pb::StreamSearchBatch,
) -> Result<Step, Status> {
    if batch.hits.is_empty() || !batch.hits.len().is_multiple_of(stride) {
        return Err(Status::internal(format!(
            "relay: child {shard} sent a batch of {} bytes, not a multiple of the \
             {stride}-byte record",
            batch.hits.len()
        )));
    }
    let sent = args
        .tx
        .send(Ok(StreamSearchResponse {
            payload: Some(stream_search_response::Payload::Batch(batch)),
        }))
        .await;
    if sent.is_err() {
        // The parent is gone: nobody reads what the children still scan for.
        fanout.cancel().await;
        return Ok(Step::Stop);
    }
    Ok(Step::Continue)
}
