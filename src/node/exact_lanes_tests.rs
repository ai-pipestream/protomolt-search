use super::*;
use crate::node::config::{half_the_processors, resolved_rerank_parallel};

const DIM: usize = 384;
/// 6 MiB of rows, which keep more lanes busy than any pool here has.
const ROWS: usize = 4096;

fn store() -> ExactVectorStore {
    let rows = (0..ROWS * DIM).map(|i| (i * 7919 % 2003) as f32 / 1001.0 - 1.0);
    ExactVectorStore::from_values(DIM, rows.collect()).unwrap()
}

fn score(lane: &HeldLane, store: &ExactVectorStore) -> ScoredSlots {
    let slots: Vec<usize> = (0..ROWS).collect();
    lane.score(store, &[0.25; DIM], &slots).unwrap()
}

/// A request that is alone scores on every lane, and gives back all but its
/// own after each piece.
#[tokio::test]
async fn a_lone_request_scores_on_every_lane() {
    let (pool, store) = (ExactLanes::new(4), store());
    let lane = pool.hold().await.unwrap();
    for _ in 0..2 {
        assert_eq!(score(&lane, &store).tasks, 4);
        assert_eq!(pool.free.available_permits(), 3);
    }
    drop(lane);
    assert_eq!(pool.free.available_permits(), 4);
}

/// A request takes no lane that its rows leave idle: the others can have it.
#[tokio::test]
async fn a_request_takes_only_the_lanes_its_rows_keep_busy() {
    let (pool, store) = (ExactLanes::new(4), store());
    let lane = pool.hold().await.unwrap();
    // Each full MiB of rows keeps a lane busy.
    for (mib, lanes) in [(0.5, 1), (2.5, 2), (6.0, 4)] {
        let rows = (mib * (1 << 20) as f64) as usize / (DIM * 4);
        let slots: Vec<usize> = (0..rows).collect();
        let mut held = None;
        let scored = store
            .score_slots_on(&[0.25; DIM], &slots, pool.size, |useful| {
                held.insert(lane.lanes_for(useful)).0
            })
            .unwrap();
        assert_eq!(pool.free.available_permits(), 4 - lanes, "{rows} rows");
        assert_eq!(scored.tasks as usize, lanes, "{rows} rows");
        drop(held);
        assert_eq!(lane.score(&store, &[0.25; DIM], &slots).unwrap(), scored);
    }
}

/// The lanes a request was given are nobody else's until it has scored.
#[tokio::test]
async fn the_lanes_stay_taken_while_the_rows_are_scored() {
    let pool = ExactLanes::new(4);
    let lane = pool.hold().await.unwrap();
    let free = || pool.free.available_permits();
    let while_scoring = lane.with_lanes(|take| {
        assert_eq!(free(), 3, "nothing is taken before it is asked for");
        assert_eq!(take(3), 3);
        free()
    });
    assert_eq!(while_scoring, 1);
    assert_eq!(free(), 3, "given back once the work is done");
}

/// Requests side by side never score on more lanes than there are, and answer
/// what a lone one does.
#[tokio::test]
async fn requests_side_by_side_share_the_lanes() {
    let (pool, store) = (ExactLanes::new(4), store());
    let first = pool.hold().await.unwrap();
    let alone = score(&first, &store);
    let second = pool.hold().await.unwrap();
    assert_eq!(score(&second, &store).tasks, 3, "one lane is the first's");
    let third = pool.hold().await.unwrap();
    let fourth = pool.hold().await.unwrap();
    for lane in [&first, &second, &third, &fourth] {
        let beside = score(lane, &store);
        assert_eq!(beside.tasks, 1, "every lane is held");
        assert_eq!(beside.rows, alone.rows);
    }
    let mut fifth = Box::pin(pool.hold());
    let polled = std::future::poll_fn(|cx| {
        std::task::Poll::Ready(std::future::Future::poll(fifth.as_mut(), cx).is_pending())
    });
    assert!(polled.await, "no fifth request runs on four lanes");
    drop(second);
    assert_eq!(
        score(&first, &store).tasks,
        1,
        "the freed lane is the fifth's"
    );
    fifth.await.unwrap();
}

/// The default is half the processors, and a machine of any size has a lane.
#[test]
fn the_default_is_half_the_processors_rounded_up() {
    let lanes = [1, 2, 3, 4, 5, 8, 128].map(half_the_processors);
    assert_eq!(lanes, [1, 1, 2, 2, 3, 4, 64]);
    let processors = std::thread::available_parallelism().unwrap().get();
    assert_eq!(resolved_rerank_parallel(0), half_the_processors(processors));
    assert_eq!(resolved_rerank_parallel(7), 7);
}

/// One query scans every shard of a process at once, on the same processors.
#[test]
fn shards_configured_alike_share_one_pool() {
    let pools = [ExactLanes::shared(3), ExactLanes::shared(3)];
    assert!(Arc::ptr_eq(&pools[0].free, &pools[1].free));
    assert_eq!(pools[0].free.available_permits(), 3);
    assert_eq!(ExactLanes::shared(5).free.available_permits(), 5);
}
