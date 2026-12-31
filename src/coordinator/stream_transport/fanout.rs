//! The open stream fan-out: signal lanes, cancellation and inbound messages.

use super::CopyRole;
use super::*;
use crate::stats_identity::stale_stats_epoch_status;

/// One open `StreamSearch` fan-out: a merged inbound lane plus the
/// per-shard signal lanes (authoritative stream sender + optional UDP token).
/// Shared by every streaming consumer — plain top-k, document mode,
/// and the decomposed hybrid — which differ only in what they do with
/// the batches and which floor they derive.
pub(crate) struct StreamFanout {
    /// The read barrier of a scoped scan.
    pub(in crate::coordinator) admission: Option<Arc<crate::vector_read::VectorReadBarrier>>,
    /// When every admitted shard's read receipt must be in.
    pub(in crate::coordinator) receipt_by: tokio::time::Instant,
    // Own response readers so cancellation, setup failure and successful
    // completion all release the underlying RPC streams.
    pub(in crate::coordinator) readers: tokio::task::JoinSet<()>,
    pub(in crate::coordinator) reader_aborts: Vec<Option<tokio::task::AbortHandle>>,
    pub(in crate::coordinator) merged_rx: mpsc::Receiver<super::CopyDelivery>,
    pub(in crate::coordinator) floor_txs: Vec<Option<mpsc::Sender<StreamSearchRequest>>>,
    pub(in crate::coordinator) udp_lanes: Vec<Option<(u64, std::net::SocketAddr)>>,
    pub(in crate::coordinator) udp_socket: Option<Arc<std::net::UdpSocket>>,
    /// Signing key and monotonic sequence shared across all UDP lanes of this
    /// fan-out; nodes ignore sequences at or behind the newest applied frame.
    pub(in crate::coordinator) udp_key: Option<crate::security::UdpKey>,
    pub(in crate::coordinator) udp_seq: Arc<std::sync::atomic::AtomicU32>,
    /// The request in whose health record a shard that fails or times out
    /// on this fan-out is marked.
    pub(in crate::coordinator) scope: Option<Arc<crate::coordinator::request_scope::RequestScope>>,
    /// Per shard, the copy that answers for it.
    pub(in crate::coordinator) addresses: Vec<String>,
    /// Per shard, the copy to ask when the answering one fails, until the
    /// fan-out asks it or no longer needs it (`failover.rs`).
    pub(in crate::coordinator) failovers: Vec<Option<super::failover::StreamFailover>>,
    /// The shard whose copy broke after its scan while another copy was at
    /// hand, with the error as it was received (`stream_run/takeover.rs`).
    pub(in crate::coordinator) broke_after_scan: Option<(usize, Status)>,
    /// Per shard, its replica while it races the primary (`race.rs`).
    pub(in crate::coordinator) races: Vec<Option<super::failover::OpenCopy>>,
    /// Per shard, the copies it opened and the one answering (`copy_tag.rs`).
    pub(in crate::coordinator) copies: Vec<super::ShardCopies>,
    /// The memory of the rows collected from it.
    pub(in crate::coordinator) held: crate::coordinator::ResultHold,
}

/// A consumer's shard timeout. Once it has passed, it counts down the
/// deliveries that were already queued then; those are still read.
#[cfg(feature = "net")]
pub(crate) struct ShardDeadline {
    at: tokio::time::Instant,
    queued_then: Option<usize>,
}

#[cfg(feature = "net")]
impl ShardDeadline {
    pub(crate) fn new(at: tokio::time::Instant) -> Self {
        Self {
            at,
            queued_then: None,
        }
    }
}

/// What the merged lane of a fan-out delivered next.
pub(crate) enum Inbound {
    Message(usize, Box<StreamSearchResponse>),
    /// The shard closed its stream.
    Closed(usize),
    /// The shard failed, with the error as it was received.
    Failed(usize, Status),
}

impl Inbound {
    pub(super) fn of(shard: usize, item: Result<Option<StreamSearchResponse>, Status>) -> Self {
        match item {
            Ok(Some(message)) => Self::Message(shard, Box::new(message)),
            Ok(None) => Self::Closed(shard),
            Err(error) => Self::Failed(shard, error),
        }
    }

    /// The shard that delivered it.
    pub(crate) fn shard(&self) -> usize {
        match self {
            Self::Message(shard, _) | Self::Closed(shard) | Self::Failed(shard, _) => *shard,
        }
    }
}

impl StreamFanout {
    /// Send one typed frame to a lane, signed when a key is configured.
    pub(in crate::coordinator) fn send_signal(
        &self,
        socket: &std::net::UdpSocket,
        target: std::net::SocketAddr,
        frame: [u8; crate::stream_signal::FRAME_LEN],
    ) {
        match &self.udp_key {
            Some(key) => {
                let seq = self
                    .udp_seq
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
                    + 1;
                let signed = crate::stream_signal::sign(key, seq, &frame);
                let _ = socket.send_to(&signed, target);
            }
            None => {
                let _ = socket.send_to(&frame, target);
            }
        }
    }

    pub(in crate::coordinator) fn send_udp_cancel(&self) {
        let Some(socket) = self.udp_socket.as_deref() else {
            return;
        };
        for (shard, tx) in self.floor_txs.iter().enumerate() {
            if tx.is_none() {
                continue;
            }
            if let Some((token, target)) = self.udp_lanes[shard] {
                self.send_signal(socket, target, crate::stream_signal::encode_cancel(token));
            }
        }
    }

    /// Abandon every unfinished shard. UDP goes first for low latency; the
    /// matching gRPC Stop is enqueued within one bounded grace period. If a
    /// peer no longer drains requests, abort its response reader to close the
    /// RPC instead of waiting forever. Neither path certifies completion.
    pub(crate) async fn cancel(&mut self) {
        self.send_udp_cancel();
        let mut senders: Vec<mpsc::Sender<StreamSearchRequest>> =
            self.floor_txs.iter_mut().filter_map(Option::take).collect();
        senders.extend(self.racing_senders());
        send_stream_stops(senders).await;
        self.readers.abort_all();
    }

    pub(crate) async fn cancel_with<T>(&mut self, status: Status) -> Result<T, Status> {
        self.cancel().await;
        Err(status)
    }

    /// Take the request lanes of every racing replica, cancelling each on
    /// its signal lane.
    fn racing_senders(&mut self) -> Vec<mpsc::Sender<StreamSearchRequest>> {
        let races: Vec<_> = self.races.iter_mut().filter_map(Option::take).collect();
        if let Some(socket) = self.udp_socket.as_deref() {
            for (token, target) in races.iter().filter_map(|race| race.lane) {
                self.send_signal(socket, target, crate::stream_signal::encode_cancel(token));
            }
        }
        races.into_iter().map(|race| race.requests).collect()
    }

    pub(crate) fn mark_completed(&mut self, shard: usize) {
        self.floor_txs[shard] = None;
        self.udp_lanes[shard] = None;
        self.failovers[shard] = None;
    }

    /// Wait until the read barrier has settled: opened, or closed by a
    /// failure the readers then report on the merged lane. Every reader
    /// settles its own shard by `receipt_by`.
    pub(crate) async fn admitted(&self) {
        if let Some(admission) = &self.admission {
            let _ = tokio::time::timeout_at(self.receipt_by, admission.wait()).await;
        }
    }

    /// Go on without a shard: stop it and close its lanes. The caller
    /// ignores whatever the shard had already queued on the merged lane.
    pub(crate) fn leave_out(&mut self, shard: usize) {
        if let (Some(socket), Some((token, target))) =
            (self.udp_socket.as_deref(), self.udp_lanes[shard])
        {
            self.send_signal(socket, target, crate::stream_signal::encode_cancel(token));
        }
        if let Some(tx) = self.floor_txs[shard].take() {
            let _ = tx.try_send(StreamSearchRequest {
                payload: Some(stream_search_request::Payload::Stop(StopStreamSearch {})),
            });
        }
        self.udp_lanes[shard] = None;
        self.failovers[shard] = None;
        if let Some(reader) = self.reader_aborts[shard].take() {
            reader.abort();
        }
        self.primary_won(shard);
    }

    /// The next delivery of the merged lane from a copy that answers for
    /// its shard or races for it, with what that copy is to the shard and
    /// a shard's failure as it was received (`copy_tag.rs`).
    pub(crate) async fn next_delivery(&mut self) -> Result<(CopyRole, Inbound), Status> {
        loop {
            let Some(delivery) = self.merged_rx.recv().await else {
                return Err(Status::internal("stream fan-out ended without all shards"));
            };
            if let Some(admitted) = self.admit(delivery) {
                return Ok(admitted);
            }
        }
    }

    /// The next delivery from a copy that answers for its shard, for a
    /// consumer that races no copies.
    pub(crate) async fn next_inbound(&mut self) -> Result<Inbound, Status> {
        loop {
            if let (CopyRole::Answering, inbound) = self.next_delivery().await? {
                return Ok(inbound);
            }
        }
    }

    /// How many deliveries wait on the merged lane at this instant.
    pub(crate) fn queued(&self) -> usize {
        self.merged_rx.len()
    }

    /// [`Self::next_delivery`], when one already waits on the merged lane.
    pub(crate) fn queued_delivery(&mut self) -> Option<(CopyRole, Inbound)> {
        while let Ok(delivery) = self.merged_rx.try_recv() {
            if let Some(admitted) = self.admit(delivery) {
                return Some(admitted);
            }
        }
        None
    }

    /// [`Self::next_inbound`], when one already waits on the merged lane.
    #[cfg(any(test, feature = "net"))]
    pub(crate) fn queued_inbound(&mut self) -> Option<Inbound> {
        while let Some((role, inbound)) = self.queued_delivery() {
            if role == CopyRole::Answering {
                return Some(inbound);
            }
        }
        None
    }

    /// The next inbound message: `Ok(Some((shard, msg)))` for a payload,
    /// `Ok(None)` for what leaves a shard's answer as it is (callers just
    /// continue), and an error for a shard failure or a protocol break, as
    /// [`Self::message`] reads each delivery.
    #[cfg(any(test, feature = "net"))]
    pub(crate) async fn next_message(
        &mut self,
        summaries: &[Option<StreamSearchSummary>],
        ends_at_summary: bool,
    ) -> Result<Option<(usize, StreamSearchResponse)>, Status> {
        let inbound = self.next_inbound().await?;
        self.message(inbound, summaries, ends_at_summary)
    }

    /// One delivery as `next_message` returns it. A shard whose summary is
    /// in, on a stream that `ends_at_summary` and so asks it nothing more,
    /// has given its whole answer: its stream going away after that
    /// changes nothing, and is read as a close. A stream that does not end
    /// at its summary stays open for the identity exchange, so its close
    /// breaks the protocol.
    pub(in crate::coordinator) fn message(
        &self,
        inbound: Inbound,
        summaries: &[Option<StreamSearchSummary>],
        ends_at_summary: bool,
    ) -> Result<Option<(usize, StreamSearchResponse)>, Status> {
        match inbound {
            Inbound::Message(shard, message) => Ok(Some((shard, *message))),
            Inbound::Closed(shard) if ends_at_summary => {
                closed_after_summary(shard, summaries).map(|()| None)
            }
            Inbound::Closed(shard) => Err(Status::internal(format!(
                "shard {shard} closed its stream before its identity exchange"
            ))),
            Inbound::Failed(shard, error)
                if ends_at_summary
                    && summaries[shard].is_some()
                    && crate::query_status::went_away(&error) =>
            {
                Ok(None)
            }
            Inbound::Failed(shard, error) => {
                self.mark_failed(shard, &error);
                Err(shard_failure(shard, &error))
            }
        }
    }

    /// `shard`'s copy broke after its scan, when its rows are in and only
    /// their candidates are missing. Returns the error that ends this
    /// fan-out, when another copy is at hand that may answer in its place.
    pub(in crate::coordinator) fn breaks_after_scan(
        &mut self,
        shard: usize,
        error: &Status,
    ) -> Option<Status> {
        let other = self.failovers[shard].is_some();
        (other && crate::query_status::replica_may_answer(error)).then(|| {
            self.broke_after_scan = Some((shard, error.clone()));
            shard_failure(shard, error)
        })
    }

    /// The copy that answers for `shard` failed, and the other one is left to answer.
    pub(in crate::coordinator) fn copy_failed(&self, shard: usize, error: &Status) {
        if let Some(scope) = &self.scope {
            scope.copy_failed(shard, &self.addresses[shard], error);
        }
    }

    /// The copy that answers for `shard` failed after giving an answer that stands:
    /// its health is marked, and the failure ended nothing.
    pub(crate) fn did_without(&self, shard: usize, error: &Status) {
        if let Some(scope) = &self.scope {
            scope.did_without(shard, &self.addresses[shard], error);
        }
    }

    /// The replica that raced the copy that answers for `shard` failed.
    pub(in crate::coordinator) fn racer_failed(&self, shard: usize, error: &Status) {
        if let (Some(scope), Some(address)) = (&self.scope, self.other_address(shard)) {
            scope.copy_failed(shard, address, error);
        }
    }

    /// Mark the health of a shard that failed or timed out on this fan-out.
    pub(in crate::coordinator) fn mark_failed(&self, shard: usize, error: &Status) {
        if let Some(scope) = &self.scope {
            scope.failed(shard, &self.addresses[shard], error);
        }
    }

    /// [`Self::next_message`] for a consumer that fails its query when the
    /// shards have not finished by `deadline`. A delivery that was already
    /// here when the deadline passed counts before it does; the deliveries
    /// are counted then, so a shard that never stops sending still times
    /// out. A shard whose delivery ends the query is not marked late.
    #[cfg(feature = "net")]
    pub(crate) async fn next_message_by(
        &mut self,
        deadline: &mut ShardDeadline,
        summaries: &[Option<StreamSearchSummary>],
        ends_at_summary: bool,
    ) -> Result<Option<(usize, StreamSearchResponse)>, Status> {
        if deadline.queued_then.is_none() {
            let next = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline.at) => None,
                next = self.next_message(summaries, ends_at_summary) => Some(next),
            };
            if let Some(next) = next {
                return next;
            }
            deadline.queued_then = Some(self.queued());
        }
        let error = Status::deadline_exceeded("vector stream exceeded the shard timeout");
        let left = deadline
            .queued_then
            .expect("counted when the deadline passed");
        let inbound = if left > 0 {
            self.queued_inbound()
        } else {
            None
        };
        if let Some(inbound) = inbound {
            deadline.queued_then = Some(left - 1);
            let from = inbound.shard();
            let read = self.message(inbound, summaries, ends_at_summary);
            if read.is_err() {
                self.mark_scanning(summaries, &error, Some(from));
            }
            return read;
        }
        self.mark_scanning(summaries, &error, None);
        Err(error)
    }

    /// Mark every shard without a summary, apart from `ended`, as having
    /// `error`: those were still scanning.
    #[cfg(feature = "net")]
    fn mark_scanning(
        &self,
        summaries: &[Option<StreamSearchSummary>],
        error: &Status,
        ended: Option<usize>,
    ) {
        for (shard, summary) in summaries.iter().enumerate() {
            if summary.is_none() && Some(shard) != ended {
                self.mark_failed(shard, error);
            }
        }
    }
}

/// The error a shard's failure ends the query with. It keeps the code the
/// failure counts under, so a query that fails is reported for what
/// stopped it, and says so when the shard's data had moved on.
pub(crate) fn shard_failure(shard: usize, error: &Status) -> Status {
    if is_stale_stats(error) {
        return stale_stats_epoch_status(format_args!("shard {shard} failed: {}", error.message()));
    }
    let code = crate::query_status::shard_code(error);
    Status::new(code, format!("shard {shard} failed: {error}"))
}

/// A stream may close only once its summary has arrived.
pub(crate) fn closed_after_summary(
    shard: usize,
    summaries: &[Option<StreamSearchSummary>],
) -> Result<(), Status> {
    if summaries[shard].is_none() {
        return Err(Status::internal(format!(
            "shard {shard} closed its stream without a summary"
        )));
    }
    Ok(())
}

impl Drop for StreamFanout {
    fn drop(&mut self) {
        if self.floor_txs.iter().all(Option::is_none) && self.races.iter().all(Option::is_none) {
            return;
        }
        self.send_udp_cancel();
        let mut senders: Vec<mpsc::Sender<StreamSearchRequest>> =
            self.floor_txs.iter_mut().filter_map(Option::take).collect();
        senders.extend(self.racing_senders());
        let readers = std::mem::take(&mut self.readers);
        let send_stops = async move {
            send_stream_stops(senders).await;
            drop(readers);
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(send_stops);
        }
    }
}

/// One grace period for the entire fan-out, including full request lanes.
/// Dropping the owned senders and reader tasks then closes abandoned RPCs.
pub(in crate::coordinator) async fn send_stream_stops(
    senders: Vec<mpsc::Sender<StreamSearchRequest>>,
) {
    let _ = tokio::time::timeout(Duration::from_millis(250), async move {
        let mut sends = tokio::task::JoinSet::new();
        for tx in senders {
            sends.spawn(async move {
                let _ = tx
                    .send(StreamSearchRequest {
                        payload: Some(stream_search_request::Payload::Stop(StopStreamSearch {})),
                    })
                    .await;
            });
        }
        while sends.join_next().await.is_some() {}
    })
    .await;
}
