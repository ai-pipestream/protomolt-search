//! A replica raced beside a slow primary and stopped, then opened again when
//! the primary fails: two streams on one node, which finds each by its floor
//! token alone. What still comes for the stopped racer must not reach the
//! stream that answers for the shard.

use super::*;
use crate::coordinator::{CoordinatorServiceImpl, RequestFilters, StreamFanout, StreamOpen};
use crate::stream_signal::{encode_cancel, encode_floor};
use std::sync::atomic::Ordering;
use std::sync::Weak;
use tokio::sync::OwnedSemaphorePermit;

const DIM: usize = 16;
const ALL_SLOTS: u32 = 2;

/// Wait until `find` answers.
async fn until<T>(mut find: impl FnMut() -> Option<T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            if let Some(found) = find() {
                return found;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the node reaches the state the test waits for")
}

/// A registered stream: its token, and its signals without holding them.
type Registered = (u64, Weak<StreamSignals>);

/// The node's one registered stream whose signals are not `other`'s.
fn registered(node: &NodeServiceImpl, other: Option<&Registered>) -> Option<Registered> {
    let streams = node.stream_signals.lock().unwrap();
    let mut found = streams
        .iter()
        .map(|(&token, signals)| (token, Arc::downgrade(signals)))
        .filter(|(_, signals)| other.is_none_or(|(_, old)| !signals.ptr_eq(old)));
    let stream = found.next();
    assert!(found.next().is_none(), "one stream at a time is new");
    stream
}

/// A shard whose replica was raced, stopped when its primary answered, and
/// opened again when the primary failed.
///
/// An FP32 scan waits for the node's rerank slots before it starts, first
/// come first served, so the slots held here keep both streams open. A scan
/// whose caller keeps few rows waits for nothing before that, and the test
/// and the node share one thread: a stream the node has registered is
/// already in the queue.
struct RacedShard {
    node: NodeServiceImpl,
    racer: Registered,
    fresh: Registered,
    /// The slots both streams wait for.
    held: Option<OwnedSemaphorePermit>,
    /// The place in the queue between the two streams.
    between: tokio::task::JoinHandle<OwnedSemaphorePermit>,
    _fanout: StreamFanout,
}

impl RacedShard {
    async fn open() -> Self {
        let config = NodeConfig {
            rerank_parallel: ALL_SLOTS as usize,
            ..crate::harness::stated_embedding(crate::harness::TEST_MODEL, DIM)
        };
        let node = NodeServiceImpl::new(None, config);
        let slots = Arc::clone(&node.rerank_slots);
        let held = Arc::clone(&slots).acquire_many_owned(ALL_SLOTS).await;
        let (replica, _) = crate::harness::serve_node(node.clone()).await;
        // Nothing listens at the primary: the test decides the race itself.
        let coordinator = CoordinatorServiceImpl::new(vec!["http://127.0.0.1:1".into()])
            .with_replicas(vec![Some(replica)])
            .with_vector_field("vector", crate::harness::TEST_MODEL);
        let filters = RequestFilters {
            exact_fp32_scan: true,
            ..Default::default()
        };
        let vector = crate::harness::unit_vectors(1, DIM, 0x202);
        let open = StreamOpen::new("raced", &vector, None, Some(4), false, &filters, None)
            .unwrap()
            .keeping(Some(4), None)
            .with_replica_failover();
        let mut fanout = coordinator.open_stream_context(open, None).unwrap();
        assert!(fanout.hedge(0, f32::NEG_INFINITY));
        let racer = until(|| registered(&node, None)).await;
        let between = tokio::spawn(async { slots.acquire_many_owned(ALL_SLOTS).await.unwrap() });
        tokio::task::yield_now().await;
        fanout.primary_won(0);
        assert!(fanout.fail_over(0, f32::NEG_INFINITY));
        let fresh = until(|| registered(&node, Some(&racer))).await;
        Self {
            node,
            racer,
            fresh,
            held: Some(held.unwrap()),
            between,
            _fanout: fanout,
        }
    }

    /// Let the racer scan and end while the fresh stream still waits.
    async fn end_the_racer(&mut self) {
        self.held = None;
        self.held = Some((&mut self.between).await.unwrap());
        until(|| self.racer.1.upgrade().is_none().then_some(())).await;
    }

    /// The fresh stream's signals, through the token the node finds it by.
    fn fresh_signals(&self) -> Option<Arc<StreamSignals>> {
        let streams = self.node.stream_signals.lock().unwrap();
        let signals = streams.get(&self.fresh.0).cloned()?;
        self.fresh
            .1
            .ptr_eq(&Arc::downgrade(&signals))
            .then_some(signals)
    }
}

#[tokio::test]
async fn a_late_cancel_for_a_stopped_racer_spares_the_replica_that_took_over() {
    let shard = RacedShard::open().await;
    let signals = &shard.node.stream_signals;
    apply_stream_datagram(signals, None, &encode_cancel(shard.racer.0));
    apply_stream_datagram(signals, None, &encode_floor(shard.fresh.0, 0.5));
    let fresh = shard.fresh_signals().expect("the lane is the replica's");
    assert_eq!(f32::from_bits(fresh.floor.load(Ordering::Acquire)), 0.5);
    assert!(!fresh.cancelled.load(Ordering::Acquire));
}

#[tokio::test]
async fn a_stopped_racers_end_leaves_the_lane_of_the_replica_that_took_over() {
    let mut shard = RacedShard::open().await;
    shard.end_the_racer().await;
    assert!(
        shard.fresh_signals().is_some(),
        "floors and cancels no longer reach the replica's scan"
    );
}
