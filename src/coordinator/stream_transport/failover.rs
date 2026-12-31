//! A streamed shard's replica, held ready to answer for its primary.
//!
//! The unary fan-out asks a shard's replica once its primary fails; the
//! streamed one does the same here. The replica is opened with the primary's
//! own Start, its floor raised to the one the fan-out has shared by then, and
//! reads into the same merged lane under its own copy's tag (`copy_tag.rs`):
//! once it answers, what the primary had queued there no longer counts. A row
//! id is a physical locator of one copy: compaction renumbers each copy's
//! rows on its own, so the answer takes a shard's rows from one copy only.
//! The collector sets the primary's aside when it fails over and keeps them
//! only if the replica fails before sending anything. Every row the primary
//! sent that the answer held scores above the floor the replica opens at, so
//! the replica sends each of them again. The two copies share the shard
//! timeout of the fan-out, as unary ones do.
//!
//! A shard whose replica answered the seed pass of a `SEEDED_CAP` search is
//! scanned on that replica, and its primary is the copy held ready: the
//! roles below are then swapped.
//!
//! A scoped scan is pinned to the copies its read barrier admitted and gets
//! no replica here, as on the unary route.

use super::reader::StreamReader;
use super::*;
use crate::coordinator::request_entry::FanoutTerms;

type StreamInboundSender = mpsc::Sender<super::CopyDelivery>;

/// Where one copy of a shard is served.
#[derive(Clone)]
pub(super) struct CopyAt {
    addr: String,
    client: crate::link::NodeLink,
    /// Where the copy's node listens for floors and cancels.
    floor_target: Option<std::net::SocketAddr>,
}

/// What it takes to open the stream of a shard's other copy later.
#[derive(Clone)]
pub(crate) struct StreamFailover {
    /// The copy this opens.
    pub(super) to: CopyAt,
    /// The copy that answers until then.
    pub(super) from: CopyAt,
    /// The first copy's Start, without a floor token: every stream opened
    /// from this names its own ([`StreamFanout::open_copy`]).
    pub(super) start: StreamSearchRequest,
    pub(super) merged: StreamInboundSender,
    pub(super) terms: FanoutTerms,
    pub(super) receipt_by: tokio::time::Instant,
}

impl StreamFailover {
    /// The way back: opens the copy this one opened from.
    pub(super) fn back(self) -> Self {
        Self {
            to: self.from,
            from: self.to,
            ..self
        }
    }
}

impl CoordinatorServiceImpl {
    /// The other copy of a shard scanned at `from`, held ready at `to` to
    /// open with `start`. `reads` are what its reader feeds: the merged lane, the
    /// fan-out's terms and its receipt deadline.
    pub(super) fn stream_failover(
        &self,
        (from, to): (&str, &str),
        start: StreamSearchRequest,
        reads: (&StreamInboundSender, &FanoutTerms, tokio::time::Instant),
    ) -> Result<StreamFailover, Status> {
        let (merged, terms, receipt_by) = reads;
        let at = |addr: &str| {
            Ok::<_, Status>(CopyAt {
                addr: addr.to_string(),
                client: self.node_client(addr)?,
                floor_target: self.floor_target(addr),
            })
        };
        Ok(StreamFailover {
            to: at(to)?,
            from: at(from)?,
            start,
            merged: merged.clone(),
            terms: terms.clone(),
            receipt_by,
        })
    }
}

impl StreamFanout {
    /// Where the copy of `shard` is that is at hand to answer in its place.
    pub(super) fn other_address(&self, shard: usize) -> Option<&str> {
        let other = self.failovers[shard].as_ref()?;
        Some(&other.to.addr)
    }

    /// Ask `shard`'s other copy for the shard, its scan starting at `floor`
    /// (the floor the fan-out has shared, `-inf` before any). Returns false
    /// when the shard has no other copy to ask, or already asked it.
    pub(crate) fn fail_over(&mut self, shard: usize, floor: f32) -> bool {
        let Some(failover) = self.failovers[shard].take() else {
            return false;
        };
        if let Some(failed) = self.reader_aborts[shard].take() {
            failed.abort();
        }
        self.addresses[shard].clone_from(&failover.to.addr);
        let replica = self.open_copy(shard, failover, floor);
        self.answer_with(replica.tag);
        self.floor_txs[shard] = Some(replica.requests);
        self.udp_lanes[shard] = replica.lane;
        self.reader_aborts[shard] = Some(replica.reader);
        true
    }

    /// Open a new stream of `shard` on its other copy, its scan starting at
    /// `floor`, its deliveries tagged as that copy's (`copy_tag.rs`). The
    /// stream gets a floor token of its own: a node finds a stream by its
    /// token alone, so a stopped racer that shared one would take the lane
    /// of the stream opened after it, by a late cancel or by its own end.
    pub(super) fn open_copy(
        &mut self,
        shard: usize,
        failover: StreamFailover,
        floor: f32,
    ) -> OpenCopy {
        let lane = failover.to.floor_target.map(super::open::fresh_lane);
        let mut start = failover.start;
        if let Some(stream_search_request::Payload::Start(open)) = start.payload.as_mut() {
            open.initial_floor = raised_floor(open.initial_floor, floor);
            open.floor_token = super::open::lane_token(lane);
            // The time left now until the copy's reads end (`receipt_by`),
            // not the time the first copy was given.
            open.caller_timeout_ms = Some(millis_until(failover.receipt_by));
        }
        let (requests_tx, requests) = mpsc::channel(64);
        requests_tx
            .try_send(start)
            .expect("fresh channel accepts the Start message");
        let tag = self.new_copy(shard);
        let reader = StreamReader {
            tag,
            addr: failover.to.addr,
            client: failover.to.client,
            requests,
            merged: failover.merged,
            admission: None,
            terms: failover.terms,
            receipt_by: failover.receipt_by,
        };
        OpenCopy {
            tag,
            requests: requests_tx,
            lane,
            reader: self.readers.spawn(reader.run()),
        }
    }
}

/// The lanes of one copy's open stream.
pub(crate) struct OpenCopy {
    /// Which copy of its shard it is (`copy_tag.rs`).
    pub(super) tag: super::CopyTag,
    pub(super) requests: mpsc::Sender<StreamSearchRequest>,
    pub(super) lane: Option<(u64, std::net::SocketAddr)>,
    pub(super) reader: tokio::task::AbortHandle,
}

/// The floor a replica opens at: the higher of the request's own and the
/// one shared so far. Rows below either cannot enter the answer.
fn raised_floor(requested: Option<f32>, shared: f32) -> Option<f32> {
    if shared == f32::NEG_INFINITY {
        return requested;
    }
    Some(requested.map_or(shared, |requested| requested.max(shared)))
}

/// The milliseconds from now to `at`, at least 1, as a relay is told them.
fn millis_until(at: tokio::time::Instant) -> u32 {
    let left = at.saturating_duration_since(tokio::time::Instant::now());
    let max = u128::from(crate::query_status::MAX_TIMEOUT_MS);
    left.as_millis().clamp(1, max) as u32
}

#[cfg(test)]
mod tests {
    use super::raised_floor;

    #[test]
    fn a_replica_opens_at_the_higher_of_the_requested_and_shared_floor() {
        assert_eq!(raised_floor(None, f32::NEG_INFINITY), None);
        assert_eq!(raised_floor(Some(0.2), f32::NEG_INFINITY), Some(0.2));
        assert_eq!(raised_floor(None, -0.5), Some(-0.5));
        assert_eq!(raised_floor(Some(0.2), 0.7), Some(0.7));
        assert_eq!(raised_floor(Some(0.9), 0.7), Some(0.9));
    }
}
