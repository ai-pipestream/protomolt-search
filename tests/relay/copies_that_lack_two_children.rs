//! Both copies of a relay lack more than one of its children.

use super::placed_hybrid::{asking, over, shard};
use super::*;
use pipestream_search::analyzer::body_spec;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::pb::{QueryCoverage, SearchRequest};
use tonic::{Code, Request, Status};

const SHARDS: usize = 5;

/// A search for all twenty rows, by vector, by words, or by both.
#[derive(Clone, Copy, Debug)]
enum By {
    Vector,
    Words,
    Both,
}

impl By {
    /// The rows and the shards that answered and did not.
    async fn ask(
        self,
        over: &CoordinatorServiceImpl,
        vectors: &[f32],
    ) -> Result<(Vec<u64>, (u32, u32)), Status> {
        let shards = |it: Option<QueryCoverage>| {
            let it = it.expect("every answer states it");
            assert_eq!(it.shards_planned, it.shards_complete + it.shards_missing);
            (it.shards_complete, it.shards_missing)
        };
        let k = 4 * SHARDS as u32;
        let (mut rows, shards): (Vec<u64>, _) = match self {
            Self::Vector => {
                let request = SearchRequest {
                    vector: vectors[..DIM].to_vec(),
                    k,
                    field: "vector".into(),
                    embedding_model: TEST_MODEL.into(),
                    ..Default::default()
                };
                let it = over.search(Request::new(request)).await?.into_inner();
                let rows = it.hits.iter().map(|hit| hit.vector_id).collect();
                (rows, shards(it.coverage))
            }
            Self::Words => {
                let request = Bm25SearchRequest {
                    text: "word".into(),
                    k,
                    analysis: Some(body_spec()),
                    ..Default::default()
                };
                let it = over.bm25_search(Request::new(request)).await?.into_inner();
                let rows = it.hits.iter().map(|hit| hit.doc_id).collect();
                (rows, shards(it.coverage))
            }
            Self::Both => {
                let mut request = asking(vectors, "", FusionMode::GlobalRank);
                request.k = k;
                let it = over.hybrid_search(Request::new(request)).await?;
                let it = it.into_inner();
                let rows = it.hits.iter().map(|hit| hit.doc_id).collect();
                (rows, shards(it.coverage))
            }
        };
        rows.sort_unstable();
        Ok((rows, shards))
    }
}

/// The answer has the rows of the child that is left, also when the coordinator never
/// heard how many shards that relay stands for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_child_that_both_copies_of_a_relay_still_have_is_in_the_answer() {
    let vectors = unit_vectors(4 * SHARDS, DIM, 0x510_0399);
    let faults: [Faults; SHARDS] = Default::default();
    let mut nodes = Vec::new();
    for (index, faults) in faults.iter().enumerate() {
        let node = shard(4 * index, &[2000, 2001, 2002, 2003], &["year"], &vectors);
        nodes.push(serve_faulty(node, faults.clone()).await);
    }
    let addrs: Vec<String> = nodes.iter().map(|(addr, _)| addr.clone()).collect();
    let partial = |over: CoordinatorServiceImpl| {
        let limits = FanoutLimits::default();
        over.with_limits(limits).with_allow_partial_results(true)
    };
    let relay = |of: &[String]| start_relay_over(partial(CoordinatorServiceImpl::new(of.to_vec())));
    let (first, _, _first) = relay(&addrs[..2]).await;
    let (last, _, _last) = relay(&addrs[2..]).await;
    let (copy, _, _copy) = relay(&addrs[2..]).await;
    for by in [By::Vector, By::Words, By::Both] {
        for stream in [false, true] {
            for heard in [false, true] {
                let case = format!("{by:?}, stream {stream}, heard from before: {heard}");
                let over = partial(over(vec![first.clone(), last.clone()], stream))
                    .with_bm25_stream(stream)
                    .with_replicas(vec![None, Some(copy.clone())]);
                if heard {
                    let whole = by.ask(&over, &vectors).await.expect(&case);
                    assert_eq!(whole, ((0..20).collect(), (5, 0)), "{case}");
                }
                for faults in &faults[2..4] {
                    faults.take_down(Code::Unavailable);
                }
                let answer = by.ask(&over, &vectors).await;
                faults.iter().for_each(Faults::heal);
                let left = (0..8).chain(16..20).collect();
                assert_eq!(answer.expect(&case), (left, (3, 2)), "{case}");
            }
        }
    }
}
