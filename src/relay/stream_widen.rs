//! Widening the shards below a relay together with the parent's others: a
//! relay whose children have all finished or paused pauses itself, and hands
//! the parent's bar down.

use tokio::sync::oneshot;
use tonic::Status;

use crate::coordinator::{CoordinatorServiceImpl, StreamFanout};
use crate::pb::{stream_search_response, StreamSearchResponse, StreamUnsettled, StreamWidenBar};

use super::stream_state::{ForwardState, StreamArgs};

/// The parent's bar, until it has come or can come no more.
pub(super) struct BarLane {
    from_parent: Option<oneshot::Receiver<StreamWidenBar>>,
    /// The parent has been told that this relay is paused.
    asked: bool,
    /// When a child that cannot be told keeps its first answer.
    until: tokio::time::Instant,
}

impl BarLane {
    pub(super) fn new(
        from_parent: Option<oneshot::Receiver<StreamWidenBar>>,
        until: tokio::time::Instant,
    ) -> Self {
        Self {
            from_parent,
            asked: false,
            until,
        }
    }

    /// Whether the parent's answer is still to come.
    pub(super) fn waits(&self) -> bool {
        self.asked && self.from_parent.is_some()
    }

    /// The parent's bar, or none when it closed its side without one.
    pub(super) async fn bar(&mut self) -> Option<StreamWidenBar> {
        let Some(from_parent) = self.from_parent.as_mut() else {
            return std::future::pending().await;
        };
        let bar = from_parent.await.ok();
        self.from_parent = None;
        bar
    }

    /// Tell the parent once that nothing more comes from below without its
    /// bar. A closed parent is ignored; the forwarding loop's owner notices.
    pub(super) async fn ask(
        &mut self,
        args: &StreamArgs,
        state: &ForwardState,
    ) -> Result<(), Status> {
        if self.asked || !state.together.all_paused(state.remaining) {
            return Ok(());
        }
        self.asked = true;
        let scan = state.so_far(&args.coordinator)?;
        let unsettled = StreamUnsettled { scan: Some(scan) };
        let _ = args
            .tx
            .send(Ok(StreamSearchResponse {
                payload: Some(stream_search_response::Payload::Unsettled(unsettled)),
            }))
            .await;
        Ok(())
    }

    /// Hand the parent's bar down. Without one, and for a child it cannot
    /// reach, the children's answers so far stand.
    pub(super) async fn answer(
        &self,
        bar: Option<StreamWidenBar>,
        args: &StreamArgs,
        state: &mut ForwardState,
        fanout: &mut StreamFanout,
    ) -> Result<(), Status> {
        let unreached = match bar {
            Some(bar) => fanout.widen(&mut state.together, bar, self.until).await,
            None => state.together.shards(),
        };
        stand(args, state, fanout, unreached)
    }
}

/// Take what the paused `children` sent so far for their whole answers.
pub(super) fn stand(
    args: &StreamArgs,
    state: &mut ForwardState,
    fanout: &mut StreamFanout,
    children: Vec<usize>,
) -> Result<(), Status> {
    for child in children {
        if let Some(scan) = state.together.stand(child) {
            fanout.leave_out(child);
            state.finish_child(&args.coordinator, child, scan)?;
        }
    }
    Ok(())
}

impl ForwardState {
    /// A child paused: its certificate up to there is checked and stands in
    /// the relay's own until the child has finished.
    pub(super) fn pause_child(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: usize,
        unsettled: StreamUnsettled,
    ) -> Result<(), Status> {
        let scan = self.together.pause(shard, unsettled)?.clone();
        self.certify(coordinator, shard, &scan)?;
        coordinator.shard_gave_an_answer(shard);
        Ok(())
    }
}
