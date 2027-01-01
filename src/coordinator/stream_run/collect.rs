//! The collection loop of one streaming fan-out and its completion checks.

use super::*;
use crate::coordinator::stream_transport::{
    closed_after_summary, shard_failure, CopyRole, Inbound,
};

impl StreamRun<'_> {
    /// A stream ends at its summary unless the rerank candidates of the
    /// answer's hits are resolved afterwards.
    fn ends_at_summary(&self) -> bool {
        self.identity_limits.is_none()
    }

    /// Collect until every shard asked has certified its scan or been left
    /// out. The wait for rows starts once the read barrier has settled and
    /// lasts the shard timeout; a shard still scanning then has timed out,
    /// however many messages it goes on sending.
    pub(super) async fn collect(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
    ) -> Result<(), Status> {
        self.fanout.admitted().await;
        let deadline = coordinator.fanout_deadline();
        let mut hedge_at = coordinator
            .knobs
            .hedge_delay()
            .map(|delay| tokio::time::Instant::now() + delay);
        while self.completion.remaining > 0 {
            let bar_at = self.together.bar_at();
            let result = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => self.time_out(coordinator),
                _ = tokio::time::sleep_until(bar_at.unwrap_or(deadline)), if bar_at.is_some() => {
                    self.together.bar_due()
                }
                delivery = self.fanout.next_delivery() => {
                    delivery.and_then(|delivery| self.inbound(coordinator, delivery))
                }
                _ = tokio::time::sleep_until(hedge_at.unwrap_or(deadline)), if hedge_at.is_some() => {
                    hedge_at = None;
                    self.hedge_silent_shards();
                    Ok(())
                }
            };
            let result = match result {
                Ok(()) => self.widen(coordinator, deadline).await,
                failed => failed,
            };
            if let Err(status) = result {
                return self.fanout.cancel_with(status).await;
            }
        }
        Ok(())
    }

    pub(super) fn inbound(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        (role, inbound): (CopyRole, Inbound),
    ) -> Result<(), Status> {
        let Some(inbound) = self.route(role, inbound) else {
            return Ok(());
        };
        if !is_batch(&inbound) {
            self.share_held_floor(coordinator);
        }
        match inbound {
            // A shard the query went on without may still have messages
            // queued; nothing it says counts any more.
            Inbound::Message(shard, _) | Inbound::Closed(shard) | Inbound::Failed(shard, _)
                if self.completion.lost[shard].is_some() || self.together.stood(shard) =>
            {
                Ok(())
            }
            // A shard that paused has given an answer, and it stands when
            // the shard cannot go on from there.
            Inbound::Failed(shard, error) if self.together.is_paused(shard) => {
                self.fanout.did_without(shard, &error);
                self.stand(coordinator, shard)
            }
            Inbound::Closed(shard) if self.together.is_paused(shard) => {
                self.stand(coordinator, shard)
            }
            // A shard that certified its scan and is not asked again has
            // given its whole answer: its stream going away after that
            // changes nothing.
            Inbound::Failed(shard, error)
                if self.ends_at_summary()
                    && self.completion.summaries[shard].is_some()
                    && crate::query_status::went_away(&error) =>
            {
                Ok(())
            }
            Inbound::Message(shard, message) => self.message(coordinator, shard, *message),
            Inbound::Closed(shard) => {
                let open = self.completion.open_shards(self.ends_at_summary());
                closed_after_summary(shard, open)
            }
            Inbound::Failed(shard, error) => self.shard_failed(coordinator, shard, error),
        }
    }

    /// A delivery from the copy that answers for its shard or the replica
    /// racing it; the fan-out dropped what a stopped or replaced copy had
    /// queued (`copy_tag.rs`). After a failover the first delivery ends the
    /// wait on the rows set aside.
    fn route(&mut self, role: CopyRole, inbound: Inbound) -> Option<Inbound> {
        let shard = inbound.shard();
        match role {
            CopyRole::Stopped => return None,
            CopyRole::Racing => return self.race(shard, true, inbound),
            CopyRole::Answering if self.fanout.racing(shard) => {
                return self.race(shard, false, inbound);
            }
            CopyRole::Answering => {}
        }
        if matches!(inbound, Inbound::Message(..)) {
            self.completion.heard[shard] = true;
            self.completion.stashed[shard] = None;
        }
        Some(inbound)
    }

    /// A delivery while `shard`'s replica races its primary. A message
    /// decides the race for the copy that sent it. A copy that fails leaves
    /// the shard to the other: the primary's failure is then a failover, as
    /// on the unary route, unless it refused the request itself. Seed rows
    /// the primary had found are set aside when the replica wins.
    fn race(&mut self, shard: usize, from_replica: bool, inbound: Inbound) -> Option<Inbound> {
        match (from_replica, inbound) {
            (false, Inbound::Failed(_, error))
                if crate::query_status::replica_may_answer(&error) =>
            {
                self.fanout.copy_failed(shard, &error);
                self.fanout.replica_won(shard);
                self.set_rows_aside(shard, &error);
                None
            }
            (false, inbound) => {
                self.fanout.primary_won(shard);
                self.completion.heard[shard] = matches!(inbound, Inbound::Message(..));
                Some(inbound)
            }
            (true, inbound @ Inbound::Message(..)) => {
                self.fanout.replica_won(shard);
                self.completion.by_replica[shard] = true;
                self.completion.heard[shard] = true;
                self.take_rows(shard);
                Some(inbound)
            }
            (true, Inbound::Failed(_, error)) => {
                self.fanout.racer_failed(shard, &error);
                self.fanout.primary_won(shard);
                self.completion.replica_error[shard] = Some(error);
                None
            }
            (true, Inbound::Closed(_)) => {
                let closed = Status::internal("the replica closed its stream before answering");
                self.fanout.racer_failed(shard, &closed);
                self.fanout.primary_won(shard);
                self.completion.replica_error[shard] = Some(closed);
                None
            }
        }
    }

    /// The hedge delay passed: race the replica of every shard still
    /// scanning whose primary has sent nothing yet.
    fn hedge_silent_shards(&mut self) {
        for shard in 0..self.completion.summaries.len() {
            let silent = self.completion.scanning(shard)
                && !self.completion.heard[shard]
                && !self.completion.by_replica[shard]
                && self.completion.replica_error[shard].is_none();
            if silent {
                self.fanout.hedge(shard, self.completion.last_floor);
            }
        }
    }

    /// A shard failed. It is marked here, whatever the request then does
    /// about it: a later stage may fail the query before the request is
    /// told which shards it went on without.
    fn shard_failed(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: usize,
        error: Status,
    ) -> Result<(), Status> {
        // A shard that predates a first depth refuses it: the query is asked
        // again with a seed pass, rather than answered without the shard.
        if self.together.caps() && super::capped::refuses_first_depth(&error) {
            return Err(shard_failure(shard, &error));
        }
        if self.fail_over(shard, &error) {
            return Ok(());
        }
        if self.completion.summaries[shard].is_some() {
            if let Some(broke) = self.fanout.breaks_after_scan(shard, &error) {
                return Err(broke);
            }
        }
        let error = self.copy_error(shard, &error);
        self.fanout.mark_failed(shard, &error);
        self.go_on_without(coordinator, shard, error)
    }

    /// Ask the other copy of a shard whose copy failed while it was still
    /// scanning, as the unary fan-out does: not for a refusal, and only
    /// once. That copy starts at the floor shared so far.
    fn fail_over(&mut self, shard: usize, error: &Status) -> bool {
        let may = self.completion.scanning(shard)
            && self.completion.failed_over[shard].is_none()
            && self.completion.replica_error[shard].is_none()
            && crate::query_status::replica_may_answer(error);
        if !may {
            return false;
        }
        self.fanout.copy_failed(shard, error);
        let asked = self.fanout.fail_over(shard, self.completion.last_floor);
        if asked {
            self.set_rows_aside(shard, error);
        }
        asked
    }

    /// `shard`'s other copy answers for it from now on: the rows held from
    /// the copy that failed are set aside, with whether they may have raised
    /// a floor that was shared and that the other shards pruned under.
    pub(super) fn set_rows_aside(&mut self, shard: usize, error: &Status) {
        self.completion.failed_over[shard] = Some(error.clone());
        self.completion.by_replica[shard] = !self.completion.by_replica[shard];
        let pruned_before = self.completion.pruned_with[shard];
        let stash = self.take_rows(shard);
        self.completion.stashed[shard] = Some((stash, pruned_before));
    }

    /// Take the rows held for `shard` out of the collector, noting whether
    /// they had raised a floor the other shards pruned under.
    fn take_rows(&mut self, shard: usize) -> Stash {
        let taken = self.collector.take_shard(shard);
        let pruned_others = self.completion.floors_sent > 0 || self.seeded_cap().is_some();
        self.completion.pruned_with[shard] |= !taken.is_empty() && pruned_others;
        taken
    }

    /// The error a shard ends with: a copy's failure, or its timeout, is
    /// weighed with the failure of the copy asked before it.
    pub(super) fn copy_error(&self, shard: usize, error: &Status) -> Status {
        match (
            &self.completion.failed_over[shard],
            &self.completion.replica_error[shard],
        ) {
            (Some(replica), _) if !self.completion.by_replica[shard] => {
                crate::query_status::both_failed(shard as u32, error, replica)
            }
            (Some(primary), _) => crate::query_status::both_failed(shard as u32, primary, error),
            (None, Some(replica)) => crate::query_status::both_failed(shard as u32, error, replica),
            (None, None) => error.clone(),
        }
    }

    /// Go on without a failed shard when the request allows that for this
    /// error and the shard was still scanning; the rows its answering copy
    /// had sent stay in the collector, because floors derived from them have
    /// already pruned the other shards. The query fails with the error
    /// otherwise.
    fn go_on_without(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: usize,
        error: Status,
    ) -> Result<(), Status> {
        if !self.completion.scanning(shard) || !coordinator.fanout_terms().may_lose(&error) {
            return Err(shard_failure(shard, &error));
        }
        // A copy that failed before sending anything leaves the answer the
        // rows held from the copy asked before it.
        if let Some((stash, pruned_before)) = self.completion.stashed[shard].take() {
            self.collector.restore(stash)?;
            self.completion.pruned_with[shard] = pruned_before;
        }
        self.fanout.leave_out(shard);
        self.completion.lose(shard, error, self.started.elapsed());
        Ok(())
    }

    /// The shard timeout passed. A message that was already here counts
    /// before the deadline does; every shard still scanning after those has
    /// timed out, and is marked so wherever the query ends.
    fn time_out(&mut self, coordinator: &CoordinatorServiceImpl) -> Result<(), Status> {
        let error = Status::deadline_exceeded("vector stream exceeded the shard timeout");
        for _ in 0..self.fanout.queued() {
            if self.completion.remaining == 0 {
                return Ok(());
            }
            let Some(delivery) = self.fanout.queued_delivery() else {
                break;
            };
            let from = delivery.1.shard();
            if let Err(status) = self.inbound(coordinator, delivery) {
                self.mark_late(&error, Some(from));
                return Err(status);
            }
        }
        self.share_held_floor(coordinator);
        self.stand_at_timeout(coordinator)?;
        for shard in self.mark_late(&error, None) {
            let error = self.late_error(shard, &error);
            self.go_on_without(coordinator, shard, error)?;
        }
        Ok(())
    }

    /// As [`Self::copy_error`], for a timeout: when both copies were still raced, it
    /// is the timeout of both.
    fn late_error(&self, shard: usize, timeout: &Status) -> Status {
        match &self.fanout.races[shard] {
            Some(_) => crate::query_status::both_failed(shard as u32, timeout, timeout),
            None => self.copy_error(shard, timeout),
        }
    }

    /// Mark every shard still scanning, apart from `ended`, whose own
    /// delivery ended the query, as timed out; returns them.
    fn mark_late(&self, error: &Status, ended: Option<usize>) -> Vec<usize> {
        let late: Vec<usize> = (0..self.completion.summaries.len())
            .filter(|shard| Some(*shard) != ended && self.completion.scanning(*shard))
            .collect();
        for shard in &late {
            self.fanout
                .mark_failed(*shard, &self.late_error(*shard, error));
        }
        late
    }

    fn message(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: usize,
        message: StreamSearchResponse,
    ) -> Result<(), Status> {
        if self.completion.summaries[shard].is_some() {
            return Err(after_certificate(shard, &message));
        }
        let ends_at_summary = self.ends_at_summary();
        let summary = match message.payload {
            Some(stream_search_response::Payload::Batch(batch)) => {
                self.together.check_rows(shard)?;
                return self.batch(coordinator, shard, batch);
            }
            Some(stream_search_response::Payload::Unsettled(unsettled)) if ends_at_summary => {
                return self.paused(shard, unsettled);
            }
            Some(stream_search_response::Payload::IdentityReady(ready)) if !ends_at_summary => {
                ready
                    .scan
                    .ok_or_else(|| Status::internal("IdentityReady has no scan certificate"))?
            }
            // A shard that was told the bar and abandoned the wider walk
            // (it was cancelled) did not complete the scan past the pause:
            // its answer up to there stands, as it would had it failed.
            Some(stream_search_response::Payload::Summary(summary))
                if ends_at_summary
                    && self.together.is_paused(shard)
                    && !summary.certified()
                    && summary.issues.is_empty() =>
            {
                return self.stand(coordinator, shard);
            }
            Some(stream_search_response::Payload::Summary(summary)) if ends_at_summary => summary,
            Some(stream_search_response::Payload::Summary(_)) => {
                return Err(Status::failed_precondition(
                    "stream ended without snapshot-bound identity support or completion",
                ));
            }
            None if self.query.collect.parents() => return Ok(()),
            _ => {
                return Err(Status::internal(if ends_at_summary {
                    "unexpected identity exchange on a stream that ends at its summary"
                } else {
                    "unexpected message before IdentityReady"
                }))
            }
        };
        self.certified(coordinator, shard, summary)
    }

    /// A shard has given its whole answer, which `summary` certifies.
    pub(super) fn certified(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: usize,
        mut summary: StreamSearchSummary,
    ) -> Result<(), Status> {
        self.together.finished(shard, &mut summary);
        self.validate_summary(coordinator, shard, &summary)?;
        self.known.merge_shard(
            shard,
            &summary.geo_columns_known,
            &summary.filter_columns_known,
        )?;
        self.completion.completed(shard, summary);
        if self.ends_at_summary() {
            self.fanout.mark_completed(shard);
        }
        Ok(())
    }

    /// Broadcast a floor held back. What a failed shard's rows did to the
    /// others is read from the floors shared, so none is held past anything
    /// but another batch.
    pub(super) fn share_held_floor(&mut self, coordinator: &CoordinatorServiceImpl) {
        if let Some(floor) = self.completion.release() {
            coordinator.push_stream_floor(&self.fanout, floor);
        }
    }

    fn batch(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: usize,
        batch: crate::pb::StreamSearchBatch,
    ) -> Result<(), Status> {
        if batch.opportunistic && self.query.filters.max_opportunistic_hops.is_none() {
            return Err(crate::coordinator::opportunistic::unasked(shard));
        }
        let update = self.collector.batch(shard, batch, self.query.k)?;
        (self.fanout.held).identities(self.collector.identity_bytes())?;
        let floor = self.completion.batch(update);
        let more_wait = self.fanout.queued() > 0;
        if let Some(floor) = self.completion.hold(floor, more_wait) {
            coordinator.push_stream_floor(&self.fanout, floor);
        }
        self.collector.publish(
            coordinator,
            self.scoring_fingerprint.as_deref().unwrap_or_default(),
        );
        Ok(())
    }

    /// A shard's certificate: its whole scan, or for a relay the scans of
    /// the children it did not go on without, with the cause of each one
    /// it did.
    fn validate_summary(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: usize,
        summary: &StreamSearchSummary,
    ) -> Result<(), Status> {
        check_certificate(shard, summary)?;
        coordinator.shard_reported(
            shard,
            summary.status,
            summary.coverage,
            summary.issues.clone(),
        )?;
        if !self.query.collect.parents() {
            let told = format_args!("shard {shard}");
            summary.join_score_space(told, &mut self.scoring_fingerprint)?;
        }
        Ok(())
    }
}

/// Refuse a certificate of a scan that was not completed, unless it says
/// which of a relay's children it went on without.
pub(super) fn check_certificate(shard: usize, summary: &StreamSearchSummary) -> Result<(), Status> {
    if !summary.certified() && summary.issues.is_empty() {
        return Err(Status::internal(format!(
            "shard {shard} stopped before completing its scan"
        )));
    }
    Ok(())
}

fn is_batch(inbound: &Inbound) -> bool {
    let Inbound::Message(_, message) = inbound else {
        return false;
    };
    let payload = message.payload.as_ref();
    payload.is_some_and(|it| matches!(it, stream_search_response::Payload::Batch(_)))
}

/// A shard's certificate ends its part of the collection: a message after
/// it would count the shard twice or add rows it never certified, so the
/// request fails, naming the shard.
fn after_certificate(shard: usize, message: &StreamSearchResponse) -> Status {
    Status::internal(match message.payload {
        Some(
            stream_search_response::Payload::Summary(_)
            | stream_search_response::Payload::IdentityReady(_),
        ) => format!("shard {shard} certified its scan twice"),
        Some(stream_search_response::Payload::Batch(_)) => {
            format!("shard {shard} sent rows after certifying its scan")
        }
        _ => format!("shard {shard} sent a message after certifying its scan"),
    })
}
