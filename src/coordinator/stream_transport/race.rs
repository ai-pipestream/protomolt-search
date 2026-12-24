//! A streamed shard's replica raced beside a slow primary (a hedge).
//!
//! When a primary has sent nothing by the hedge delay, its replica is opened
//! beside it with the primary's own Start (`failover.rs`), its deliveries
//! tagged as its own copy's (`copies.rs`). The race is decided by the first message either copy
//! sends: that copy answers for the shard and the other is stopped. No row
//! is kept before the race is decided, so a shard's rows come from one copy
//! only, as after a failover. A copy that fails while racing leaves the
//! shard to the other. A primary that won and fails later fails over to a
//! fresh replica stream, as one that was never raced does; that stream is a
//! new copy, so what the stopped racer had queued is not taken for its.

use super::*;

impl StreamFanout {
    /// Race `shard`'s replica beside its primary, its scan starting at
    /// `floor`. Returns false when the shard has no replica to ask, or
    /// already asked it.
    pub(crate) fn hedge(&mut self, shard: usize, floor: f32) -> bool {
        if self.racing(shard) {
            return false;
        }
        // The replica stays at hand: a primary that wins the race may still
        // fail later, and the shard then fails over to a fresh stream.
        let Some(failover) = self.failovers[shard].clone() else {
            return false;
        };
        let replica = self.open_replica(shard, failover, floor);
        self.races[shard] = Some(replica);
        true
    }

    /// Whether `shard`'s replica races its primary.
    pub(crate) fn racing(&self, shard: usize) -> bool {
        self.races[shard].is_some()
    }

    /// The primary answers for `shard`: stop the racing replica.
    pub(crate) fn primary_won(&mut self, shard: usize) {
        if let Some(replica) = self.races[shard].take() {
            self.stop_copy(Some(replica.requests), replica.lane, Some(replica.reader));
        }
    }

    /// The racing replica answers for `shard`: stop the primary and take
    /// the replica's lanes as the shard's. No copy is left to fail over to.
    pub(crate) fn replica_won(&mut self, shard: usize) {
        let Some(replica) = self.races[shard].take() else {
            return;
        };
        self.failovers[shard] = None;
        self.answer_with(shard, replica.copy);
        let requests = self.floor_txs[shard].replace(replica.requests);
        let lane = std::mem::replace(&mut self.udp_lanes[shard], replica.lane);
        let reader = self.reader_aborts[shard].replace(replica.reader);
        self.stop_copy(requests, lane, reader);
    }

    /// Stop one copy's stream: cancel it on its signal lane, ask it to stop
    /// on its stream, and close the stream.
    pub(super) fn stop_copy(
        &self,
        requests: Option<mpsc::Sender<StreamSearchRequest>>,
        lane: Option<(u64, std::net::SocketAddr)>,
        reader: Option<tokio::task::AbortHandle>,
    ) {
        if let (Some(socket), Some((token, target))) = (self.udp_socket.as_deref(), lane) {
            self.send_signal(socket, target, crate::stream_signal::encode_cancel(token));
        }
        if let Some(requests) = requests {
            let _ = requests.try_send(StreamSearchRequest {
                payload: Some(stream_search_request::Payload::Stop(StopStreamSearch {})),
            });
        }
        if let Some(reader) = reader {
            reader.abort();
        }
    }
}
