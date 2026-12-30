//! Both copies of a relay lack more than one of its children.

use super::placed_hybrid::{asking, over, shard};
use super::*;
use pipestream_search::analyzer::body_spec;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::pb::{QueryCoverage, SearchRequest};
use tonic::{Code, Request, Status};

const SHARDS: usize = 5;

/// A search for all twenty rows: by vector, by words, by both, or by vector and then
/// scored by words.
#[derive(Clone, Copy, Debug)]
enum By {
    Vector,
    Words,
    Both,
    Cascade,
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
            Self::Both | Self::Cascade => {
                let mode = match self {
                    Self::Cascade => FusionMode::Cascade,
                    _ => FusionMode::GlobalRank,
                };
                let mut request = asking(vectors, "", mode);
                request.k = k;
                let it = over.hybrid_search(Request::new(request)).await?;
                let it = it.into_inner();
                let rows = it.hits.iter().map(|hit| hit.doc_id);
                let scored = it.cascade_hits.iter().map(|hit| hit.doc_id);
                (rows.chain(scored).collect(), shards(it.coverage))
            }
        };
        rows.sort_unstable();
        Ok((rows, shards))
    }
}

/// The children that the relay and its copy lack. The answer has what the one that has
/// more still has, and of equals either.
const LOST: [[&[usize]; 2]; 6] = [
    [&[2, 3], &[2, 3]],
    [&[2], &[2, 3, 4]],
    [&[2, 3, 4], &[2]],
    [&[2], &[3, 4]],
    [&[2, 3], &[4]],
    [&[2], &[3]],
];

/// Five shards: the first two behind a relay of their own, the others behind one that has
/// a copy, over other copies of the same shards.
struct Fleet {
    vectors: Vec<f32>,
    copies: [[Faults; SHARDS]; 2],
    relays: [String; 2],
    copy: String,
    limits: FanoutLimits,
    _nodes: Vec<Box<dyn std::any::Any + Send + Sync>>,
}

async fn fleet(limits: FanoutLimits) -> Fleet {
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
    let relay = |of: Vec<String>| {
        let below = CoordinatorServiceImpl::new(of).with_limits(limits);
        start_relay_over(below.with_allow_partial_results(true))
    };
    let (first, _, one) = relay(addrs(0).take(2).cloned().collect()).await;
    let (last, _, two) = relay(addrs(0).skip(2).cloned().collect()).await;
    let (copy, _, three) = relay(addrs(1).skip(2).cloned().collect()).await;
    Fleet {
        vectors,
        copies,
        relays: [first, last],
        copy,
        limits,
        _nodes: vec![Box::new((one, two, three))],
    }
}

impl Fleet {
    /// What is wrong with the answer when `spoil` was done to the shards `one` of the
    /// relay and `other` of its copy.
    async fn wrong(
        &self,
        by: By,
        (stream, heard): (bool, bool),
        [one, other]: [&[usize]; 2],
        spoil: fn(&Faults),
    ) -> Option<String> {
        let case = format!("{by:?}, stream {stream}, heard {heard}, {one:?} and {other:?}");
        let over = over(self.relays.to_vec(), stream)
            .with_limits(self.limits)
            .with_allow_partial_results(true)
            .with_bm25_stream(stream)
            .with_replicas(vec![None, Some(self.copy.clone())]);
        if heard {
            let whole = by.ask(&over, &self.vectors).await.expect(&case);
            assert_eq!(whole, ((0..20).collect(), (5, 0)), "{case}");
        }
        for (faults, lost) in self.copies.iter().zip([one, other]) {
            lost.iter().for_each(|shard| spoil(&faults[*shard]));
        }
        let answer = by.ask(&over, &self.vectors).await;
        self.copies.iter().flatten().for_each(Faults::heal);
        let fewest = one.len().min(other.len());
        let right = [one, other].iter().any(|lost| {
            let rows = (0..4 * SHARDS as u64).filter(|row| !lost.contains(&(*row as usize / 4)));
            let shards = ((SHARDS - fewest) as u32, fewest as u32);
            let expected = (rows.collect(), shards);
            lost.len() == fewest && answer.as_ref().is_ok_and(|answer| *answer == expected)
        });
        (!right).then(|| format!("{case}: {answer:?}"))
    }
}

/// Both copies of a relay lack children, and the answer has the rows of all that the
/// better one has left, also when the coordinator never heard how many shards the relay
/// stands for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_relays_that_lack_children_the_one_with_more_left_is_in_the_answer() {
    let fleet = fleet(FanoutLimits::default()).await;
    let down = |faults: &Faults| faults.take_down(Code::Unavailable);
    let mut wrong = Vec::new();
    for by in [By::Vector, By::Words, By::Both, By::Cascade] {
        for way in [(false, false), (false, true), (true, false), (true, true)] {
            for lost in LOST {
                wrong.extend(fleet.wrong(by, way, lost, down).await);
            }
        }
    }
    // The scan has every row by then.
    let not_scored = |faults: &Faults| faults.refuse("Bm25Rescore", Code::Unavailable);
    for lost in LOST {
        let cascade = fleet.wrong(By::Cascade, (true, true), lost, not_scored);
        wrong.extend(cascade.await);
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
}

/// The same with children that say nothing. The relay asked first waits for one, and its
/// copy still says in time what it has. When that is less, the first one is asked again.
async fn lost_to_silence(by: By) {
    let limits = FanoutLimits {
        shard_timeout: std::time::Duration::from_secs(2),
        ..Default::default()
    };
    let mut asked = tokio::task::JoinSet::new();
    for lost in LOST {
        asked.spawn(async move {
            let fleet = fleet(limits).await;
            let mut wrong = Vec::new();
            for way in [(false, false), (true, true)] {
                wrong.extend(fleet.wrong(by, way, lost, Faults::freeze).await);
            }
            wrong
        });
    }
    let wrong = asked.join_all().await.concat();
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_search_has_what_the_better_of_two_relays_with_silent_children_has() {
    lost_to_silence(By::Vector).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_word_search_has_what_the_better_of_two_relays_with_silent_children_has() {
    lost_to_silence(By::Words).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_search_has_what_the_better_of_two_relays_with_silent_children_has() {
    lost_to_silence(By::Both).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cascade_has_what_the_better_of_two_relays_with_silent_children_has() {
    lost_to_silence(By::Cascade).await;
}
