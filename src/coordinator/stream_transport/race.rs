//! A streamed shard's replica raced beside a slow primary (a hedge).
//!
//! When a primary has sent nothing by the hedge delay, its replica is opened
//! beside it with the primary's own Start (`failover.rs`), its deliveries
//! tagged as its own copy's (`copy_tag.rs`). The race is decided by the first
//! message either copy sends: that copy answers for the shard and the other
//! is stopped. No row is kept before the race is decided, so a shard's rows
//! come from one copy only, as after a failover. A copy that fails while
//! racing leaves the shard to the other. A copy that won and fails later
//! fails over to a fresh stream of the one it beat, as a primary that was
//! never raced does; that stream is a new copy, so what the stopped racer
//! had queued is not taken for its.

use super::*;

impl StreamFanout {
    /// Race `shard`'s replica beside its primary, its scan starting at
    /// `floor`. Returns false when the shard has no replica to ask, or
    /// already asked it.
    pub(crate) fn hedge(&mut self, shard: usize, floor: f32) -> bool {
        if self.racing(shard) {
            return false;
        }
        // The other copy stays at hand: the winner of the race may still
        // fail later, and the shard then fails over to a fresh stream.
        let Some(failover) = self.failovers[shard].clone() else {
            return false;
        };
        let replica = self.open_copy(shard, failover, floor);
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

    /// The racing replica answers for `shard`: stop the primary and take the
    /// replica's lanes as the shard's. The primary is now the copy at hand;
    /// the collection loop does not ask one that failed in the race again.
    pub(crate) fn replica_won(&mut self, shard: usize) {
        let Some(replica) = self.races[shard].take() else {
            return;
        };
        if let Some(other) = self.other_address(shard).map(String::from) {
            self.addresses[shard] = other;
        }
        self.failovers[shard] = self.failovers[shard]
            .take()
            .map(super::failover::StreamFailover::back);
        self.answer_with(replica.tag);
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

#[cfg(test)]
mod tests {
    use super::*;

    const PRIMARY: u64 = 1;
    const REPLICA: u64 = 2;

    /// One shard whose replica races its primary, each with a signal lane to
    /// a socket of the test's.
    struct Race {
        fanout: StreamFanout,
        primary: (
            mpsc::Receiver<StreamSearchRequest>,
            tokio::task::AbortHandle,
        ),
        replica: (
            mpsc::Receiver<StreamSearchRequest>,
            tokio::task::AbortHandle,
        ),
        signals: std::net::UdpSocket,
    }

    fn race() -> Race {
        let bind = || std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let signals = bind();
        signals.set_nonblocking(true).unwrap();
        let target = signals.local_addr().unwrap();
        let (_, merged_rx) = mpsc::channel(1);
        let mut readers = tokio::task::JoinSet::new();
        let (primary_tx, primary_rx) = mpsc::channel(8);
        let (replica_tx, replica_rx) = mpsc::channel(8);
        let primary = readers.spawn(std::future::pending());
        let replica = readers.spawn(std::future::pending());
        let mut fanout = StreamFanout {
            admission: None,
            receipt_by: tokio::time::Instant::now(),
            readers,
            reader_aborts: vec![Some(primary.clone())],
            merged_rx,
            floor_txs: vec![Some(primary_tx)],
            udp_lanes: vec![Some((PRIMARY, target))],
            udp_socket: Some(Arc::new(bind())),
            udp_key: None,
            udp_seq: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            scope: None,
            addresses: vec![String::new(); 2],
            failovers: vec![None],
            broke_after_scan: None,
            races: vec![None],
            copies: vec![Default::default()],
            held: crate::coordinator::ResultMemory::default().hold(),
        };
        let tag = fanout.new_copy(0);
        fanout.races[0] = Some(super::super::failover::OpenCopy {
            tag,
            requests: replica_tx,
            lane: Some((REPLICA, target)),
            reader: replica.clone(),
        });
        Race {
            fanout,
            primary: (primary_rx, primary),
            replica: (replica_rx, replica),
            signals,
        }
    }

    /// The one frame the race sent on the signal lanes.
    fn only_frame(signals: &std::net::UdpSocket) -> Vec<u8> {
        let mut frame = [0u8; 256];
        let started = std::time::Instant::now();
        let read = loop {
            match signals.recv(&mut frame) {
                Ok(read) => break read,
                Err(_) if started.elapsed().as_secs() < 20 => std::thread::yield_now(),
                Err(error) => panic!("no signal: {error}"),
            }
        };
        assert!(signals.recv(&mut [0u8; 256]).is_err(), "one signal only");
        frame[..read].to_vec()
    }

    /// The loser is cancelled on its signal lane, told to stop on its
    /// stream, and its reader ends; the winner hears nothing and keeps the
    /// shard's lanes.
    #[tokio::test]
    async fn the_loser_of_a_race_is_stopped_on_every_lane_and_the_winner_on_none() {
        for replica_wins in [true, false] {
            let mut race = race();
            if replica_wins {
                race.fanout.replica_won(0);
            } else {
                race.fanout.primary_won(0);
            }
            let (winner, loser) = if replica_wins {
                (&mut race.replica, &mut race.primary)
            } else {
                (&mut race.primary, &mut race.replica)
            };
            let (won, lost) = if replica_wins {
                (REPLICA, PRIMARY)
            } else {
                (PRIMARY, REPLICA)
            };
            let cancel = crate::stream_signal::encode_cancel(lost);
            assert_eq!(only_frame(&race.signals), cancel, "{replica_wins}");
            assert!(matches!(
                loser.0.try_recv().map(|asked| asked.payload),
                Ok(Some(stream_search_request::Payload::Stop(_)))
            ));
            assert!(winner.0.try_recv().is_err(), "the winner scans on");
            let ended = race.fanout.readers.join_next();
            let ended = tokio::time::timeout(Duration::from_secs(20), ended).await;
            let ended = ended.expect("the loser's reader ends").unwrap();
            assert!(ended.unwrap_err().is_cancelled());
            assert!(loser.1.is_finished() && !winner.1.is_finished());
            let lane = race.fanout.udp_lanes[0].map(|(token, _)| token);
            assert_eq!(lane, Some(won));
            assert!(!race.fanout.racing(0));
        }
    }
}
