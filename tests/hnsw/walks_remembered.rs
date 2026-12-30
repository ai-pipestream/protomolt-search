//! Whether a shard walks a graph decides how it is asked, where walks do not
//! stream. The coordinator goes by what each shard said last, so its scan can
//! go out beside the read that tells it anew. These searches meet shards that
//! say something else than they did: the scan runs a second time then, once,
//! and the answer is the one a coordinator gives that never asked before.

use super::*;
use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::harness::{start_relay_over, test_embedding, TEST_MODEL};
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{SearchRequest, SearchResponse};
use std::time::Duration;
use tonic::{Code, Status};

const ROWS: usize = 600;
const K: u32 = 10;

/// Long enough that a scan sent beside the read is out before the read ends.
const READ_DELAY: Duration = Duration::from_millis(40);

/// How a shard keeps its vectors.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kept {
    Flat,
    Graph,
}
use Kept::{Flat, Graph};

/// A node with the rows of shard `shard`, kept as `kept` says.
fn node(shard: usize, kept: Kept) -> NodeServiceImpl {
    let mut index = match kept {
        Flat => VectorIndex::create("embedded-turbovec", DIM, 4).unwrap(),
        Graph => graph_index(),
    };
    let corpus = unit_vectors(2 * ROWS, DIM, 0x3A1C_0001);
    index
        .add(&corpus[shard * ROWS * DIM..(shard + 1) * ROWS * DIM], DIM)
        .unwrap();
    let config = NodeConfig {
        vector_embedding: test_embedding(DIM),
        slot_offset: (shard * ROWS) as u64,
        ..Default::default()
    };
    NodeServiceImpl::new(Some(index), config)
}

/// One shard at an address, which can come back as another node.
struct Shard {
    number: usize,
    addr: String,
    faults: Faults,
}

impl Shard {
    async fn serve(number: usize, kept: Kept) -> Self {
        let faults = Faults::default();
        let (addr, _) = serve_faulty(node(number, kept), faults.clone()).await;
        faults.slow_answer("GetVectorBackend", READ_DELAY);
        Self {
            number,
            addr,
            faults,
        }
    }

    fn becomes(&self, kept: Kept) {
        self.faults.restart_as(node(self.number, kept));
    }

    /// How often the shard was asked for one answer, and for a stream.
    fn asked(&self) -> (usize, usize) {
        let calls = |rpc| self.faults.calls(rpc);
        (calls("SearchShard"), calls("StreamSearch"))
    }
}

fn coordinator(addrs: Vec<String>) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs)
        .with_vector_field("vector", TEST_MODEL)
        .with_stream_search(true)
        .with_stream_hnsw(false)
}

async fn search(coordinator: &CoordinatorServiceImpl) -> Result<SearchResponse, Status> {
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        k: K,
        vector: unit_vectors(1, DIM, 0x3A1C_0002),
        ..Default::default()
    };
    let answer = coordinator.search(Request::new(request)).await;
    answer.map(tonic::Response::into_inner)
}

/// The rows of an answer with their scores' bits, or the refusal.
fn told(answer: Result<SearchResponse, Status>) -> Result<Vec<(u64, u32)>, Code> {
    let rows = |answer: SearchResponse| {
        let hits = answer.hits.iter();
        hits.map(|hit| (hit.vector_id, hit.score.to_bits()))
            .collect()
    };
    answer.map(rows).map_err(|error| error.code())
}

/// Search with `coordinator`: how often `shard` was asked for one answer and
/// for a stream, once the answer is that of `fresh`, which knows no shard.
async fn scans(
    case: &str,
    shard: &Shard,
    coordinator: &CoordinatorServiceImpl,
    fresh: CoordinatorServiceImpl,
) -> (usize, usize) {
    let before = shard.asked();
    let answer = told(search(coordinator).await);
    let after = shard.asked();
    if let Ok(rows) = &answer {
        assert_eq!(rows.len(), K as usize, "{case}");
    }
    assert_eq!(answer, told(search(&fresh).await), "{case}");
    (after.0 - before.0, after.1 - before.1)
}

/// What a scan of a shard that keeps its vectors so asks it.
fn one_scan(kept: Kept) -> (usize, usize) {
    match kept {
        Flat => (0, 1),
        Graph => (1, 0),
    }
}

/// Searches over one shard that changes twice. The first search ever reads
/// first and scans once. Of the rest only the first after a change scans a
/// second time, however many follow it. Behind a relay it is the same: the
/// relay says of its shards what they say.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_first_search_after_a_change_scans_twice() {
    const FOLLOWING: usize = 4;
    for relayed in [false, true] {
        for (first, then) in [(Flat, Graph), (Graph, Flat)] {
            let shard = Shard::serve(0, first).await;
            let addrs = match relayed {
                false => vec![shard.addr.clone()],
                true => vec![
                    start_relay_over(coordinator(vec![shard.addr.clone()]))
                        .await
                        .0,
                ],
            };
            let known = coordinator(addrs.clone());
            let (mut searches, mut total) = (0, 0);
            for (round, kept) in [first, then, first].into_iter().enumerate() {
                if round > 0 {
                    shard.becomes(kept);
                }
                for search_no in 0..=FOLLOWING {
                    let case = format!("relayed {relayed}, {kept:?}, {round}.{search_no}");
                    let asked = scans(&case, &shard, &known, coordinator(addrs.clone())).await;
                    let changed = round > 0 && search_no == 0;
                    let want = if changed { (1, 1) } else { one_scan(kept) };
                    assert_eq!(asked, want, "{case}");
                    searches += 1;
                    total += asked.0 + asked.1;
                }
            }
            let changes = 2;
            assert_eq!(total, searches + changes, "relayed {relayed}, {first:?}");
        }
    }
}

/// Two shards change one after the other. While they differ, no answer can
/// rank their rows together, and every search is refused, as a first one is.
/// Once they agree again, the search that follows is whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shards_that_change_one_by_one_are_refused_in_between() {
    let shards = [Shard::serve(0, Flat).await, Shard::serve(1, Flat).await];
    let addrs: Vec<String> = shards.iter().map(|shard| shard.addr.clone()).collect();
    let known = coordinator(addrs.clone());
    let fresh = || coordinator(addrs.clone());
    assert_eq!(scans("flat", &shards[0], &known, fresh()).await, (0, 1));

    shards[1].becomes(Graph);
    for _ in 0..2 {
        let refused = search(&known).await.unwrap_err();
        let first = search(&fresh()).await.unwrap_err();
        assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
        assert_eq!(refused.message(), first.message());
    }

    shards[0].becomes(Graph);
    scans("graph", &shards[0], &known, fresh()).await;
    let settled = scans("settled", &shards[0], &known, fresh()).await;
    assert_eq!(settled, one_scan(Graph));
}

/// A shard's two copies keep their vectors differently. Whichever answers,
/// it is asked the way it has to be, and the rows are those a first search
/// finds. A search scans the copy that answers it once, but for the first
/// one after the primary comes or goes, which may do so twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_keeps_its_vectors_differently_is_asked_its_own_way() {
    for (first, second) in [(Flat, Graph), (Graph, Flat)] {
        let (primary, replica) = (Shard::serve(0, first).await, Shard::serve(0, second).await);
        let copies = || {
            coordinator(vec![primary.addr.clone()]).with_replicas(vec![Some(replica.addr.clone())])
        };
        let known = copies();
        for down in [false, true, false] {
            match down {
                true => primary.faults.take_down(Code::Unavailable),
                false => primary.faults.heal(),
            }
            let (answering, kept) = match down {
                true => (&replica, second),
                false => (&primary, first),
            };
            for search_no in 0..3 {
                let case = format!("{kept:?} answers, down {down}, search {search_no}");
                let (one, stream) = scans(&case, answering, &known, copies()).await;
                let asked = (one, stream);
                if search_no == 0 {
                    assert!(one + stream <= 2, "{case}: {asked:?}");
                } else {
                    assert_eq!(asked, one_scan(kept), "{case}");
                }
            }
        }
    }
}
