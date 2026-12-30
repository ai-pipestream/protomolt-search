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

/// The children that the relay and its copy lack, and those that are in the answer:
/// what the one that has more still has.
const LOST: [(&[usize], &[usize], &[usize]); 6] = [
    (&[2, 3], &[2, 3], &[0, 1, 4]),
    (&[2], &[2, 3, 4], &[0, 1, 3, 4]),
    (&[2, 3, 4], &[2], &[0, 1, 3, 4]),
    (&[2], &[3, 4], &[0, 1, 3, 4]),
    (&[2, 3], &[4], &[0, 1, 2, 3]),
    (&[2], &[3], &[0, 1, 3, 4]),
];

/// Both copies of a relay lack children, and the answer has the rows of all that the
/// better one has left, also when the coordinator never heard how many shards the relay
/// stands for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_relays_that_lack_children_the_one_with_more_left_is_in_the_answer() {
    let vectors = unit_vectors(4 * SHARDS, DIM, 0x510_0399);
    let copies: [[Faults; SHARDS]; 2] = Default::default();
    let mut nodes = Vec::new();
    for index in 0..SHARDS {
        let node = shard(4 * index, &[2000, 2001, 2002, 2003], &["year"], &vectors);
        for faults in &copies {
            nodes.push(serve_faulty(node.clone(), faults[index].clone()).await);
        }
    }
    let addrs = |copy: usize| nodes.iter().skip(copy).step_by(2).map(|(addr, _)| addr);
    let partial = |over: CoordinatorServiceImpl| {
        let limits = FanoutLimits::default();
        over.with_limits(limits).with_allow_partial_results(true)
    };
    let relay = |of: Vec<String>| start_relay_over(partial(CoordinatorServiceImpl::new(of)));
    let (first, _, _first) = relay(addrs(0).take(2).cloned().collect()).await;
    let (last, _, _last) = relay(addrs(0).skip(2).cloned().collect()).await;
    let (copy, _, _copy) = relay(addrs(1).skip(2).cloned().collect()).await;
    let heal = || copies.iter().flatten().for_each(Faults::heal);
    let mut wrong = Vec::new();
    for by in [By::Vector, By::Words, By::Both] {
        for (stream, heard) in [(false, false), (false, true), (true, false), (true, true)] {
            for (one, other, left) in LOST {
                let case = format!("{by:?}, stream {stream}, heard {heard}, {one:?} and {other:?}");
                let over = partial(over(vec![first.clone(), last.clone()], stream))
                    .with_bm25_stream(stream)
                    .with_replicas(vec![None, Some(copy.clone())]);
                if heard {
                    let whole = by.ask(&over, &vectors).await.expect(&case);
                    assert_eq!(whole, ((0..20).collect(), (5, 0)), "{case}");
                }
                for (faults, lost) in copies.iter().zip([one, other]) {
                    let lost = lost.iter().map(|shard| &faults[*shard]);
                    lost.for_each(|faults| faults.take_down(Code::Unavailable));
                }
                let answer = by.ask(&over, &vectors).await;
                heal();
                let rows = left.iter().map(|shard| 4 * *shard as u64);
                let rows = rows.flat_map(|first| first..first + 4).collect();
                let count = left.len() as u32;
                let expected = (rows, (count, SHARDS as u32 - count));
                if !answer.as_ref().is_ok_and(|answer| *answer == expected) {
                    wrong.push(format!("{case}: {answer:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
}
