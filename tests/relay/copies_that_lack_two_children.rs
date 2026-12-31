//! Both copies of a relay lack more than one of its children.

use super::placed_hybrid::{asking, over, shard_with_lanes};
use super::*;
use common::faulty_node::serve_faulty_in_process;
use common::in_process_node::{each_by_its_own_clock, serve_in_process};
use pipestream_search::analyzer::body_spec;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::link::NodeLink;
use pipestream_search::pb::{QueryCoverage, SearchRequest};
use pipestream_search::relay::RelayService;
use tonic::{Code, Request, Status};

const SHARDS: usize = 5;

/// A search for all twenty rows: by vector, by words, by both, by vector and then
/// scored by words, or a list of them.
#[derive(Clone, Copy, Debug)]
enum By {
    Vector,
    Words,
    Both,
    Cascade,
    Listing,
    /// Not in `SEARCHES`: it needs every shard.
    Boolean,
    /// Not in `SEARCHES`: the vector clause of a `Query`.
    Dense,
}

const SEARCHES: [By; 5] = [By::Vector, By::Words, By::Both, By::Cascade, By::Listing];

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
            Self::Listing | Self::Boolean | Self::Dense => {
                let years = common::cel_selection("years", "year >= 2000");
                let selection = match self {
                    Self::Boolean => boolean(vec![years], vec![], vec![]),
                    Self::Dense => {
                        let exhaustive = DenseExecutionMode::Exhaustive as i32;
                        common::dense_selection("d", vectors[..DIM].to_vec(), exhaustive, 0)
                    }
                    _ => years,
                };
                let request = QueryRequest {
                    k,
                    selection: Some(selection),
                    ..Default::default()
                };
                let it = over.query(Request::new(request)).await?.into_inner();
                let rows = it.hits.iter().map(|hit| hit.doc_id).collect();
                (rows, shards(it.coverage))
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

/// The relay over the first two shards and the one over the others, and then a copy of
/// each, over other copies of the same shards.
const RELAYS: [&str; 4] = [
    "in-process://first",
    "in-process://last",
    "in-process://first-copy",
    "in-process://last-copy",
];

/// Five shards and their relays, in this process: a test may run them on a paused clock.
struct Fleet {
    vectors: Vec<f32>,
    copies: [[Faults; SHARDS]; 2],
    relays: [NodeLink; 4],
    /// The shards themselves, by copy.
    shards: [Vec<NodeLink>; 2],
    limits: FanoutLimits,
}

fn fleet(limits: FanoutLimits) -> Fleet {
    let vectors = unit_vectors(4 * SHARDS, DIM, 0x510_0399);
    let copies: [[Faults; SHARDS]; 2] = Default::default();
    // To wait for lanes that another test uses is to a paused clock as if nothing were
    // left to do.
    static FLEETS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let lanes = 100 + FLEETS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nodes: Vec<_> = (0..SHARDS)
        .map(|at| {
            let years = [2000, 2001, 2002, 2003];
            shard_with_lanes(lanes, 4 * at, &years, &["year"], &vectors)
        })
        .collect();
    let links: std::cell::RefCell<[Vec<NodeLink>; 2]> = Default::default();
    let relay = |copy: usize, shards: std::ops::Range<usize>| {
        let name = |at: usize| format!("in-process://{copy}-{at}");
        let below = CoordinatorServiceImpl::new(shards.clone().map(name).collect());
        let below = shards.fold(below, |below, at| {
            let faults = copies[copy][at].clone();
            let (link, _) = serve_faulty_in_process(nodes[at].clone(), faults);
            links.borrow_mut()[copy].push(link.clone());
            below.with_link(&name(at), link)
        });
        let below = below.with_limits(limits).with_allow_partial_results(true);
        let relay = RelayService::new(std::sync::Arc::new(below));
        serve_in_process(relay.into_server(pipestream_search::MAX_MESSAGE_BYTES)).0
    };
    let (first, last) = (0..2, 2..SHARDS);
    let relays = [
        relay(0, first.clone()),
        relay(0, last.clone()),
        relay(1, first),
        relay(1, last),
    ];
    Fleet {
        vectors,
        copies,
        relays,
        shards: links.into_inner(),
        limits,
    }
}

impl Fleet {
    /// A coordinator over the shards themselves, each with its copy, for complete answers.
    fn over_shards(&self, stream: bool) -> CoordinatorServiceImpl {
        let name = |copy: usize| move |at: usize| format!("in-process://{copy}-{at}");
        let over = over((0..SHARDS).map(name(0)).collect(), stream)
            .with_limits(self.limits)
            .with_allow_partial_results(false)
            .with_bm25_stream(stream)
            .with_replicas((0..SHARDS).map(name(1)).map(Some).collect());
        let links = (0..2).flat_map(|copy| (0..SHARDS).map(move |at| (copy, at)));
        links.fold(over, |over, (copy, at)| {
            over.with_link(&name(copy)(at), self.shards[copy][at].clone())
        })
    }

    /// A coordinator that knows the copy of the last relay and, if `both`, of the first.
    fn over(&self, stream: bool, both: bool) -> CoordinatorServiceImpl {
        let [first, last, first_copy, last_copy] = RELAYS.map(String::from);
        let over = over(vec![first, last], stream)
            .with_limits(self.limits)
            .with_allow_partial_results(true)
            .with_bm25_stream(stream)
            .with_replicas(vec![both.then_some(first_copy), Some(last_copy)]);
        let links = RELAYS.iter().zip(&self.relays);
        links.fold(over, |over, (name, link)| {
            over.with_link(name, link.clone())
        })
    }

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
        let over = self.over(stream, false);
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
    let fleet = fleet(FanoutLimits::default());
    let down = |faults: &Faults| faults.take_down(Code::Unavailable);
    let mut wrong = Vec::new();
    for by in SEARCHES {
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
///
/// The copy has an eighth of the shard timeout for that. The clock is paused, so it is
/// late only when it waits longer than it was told to, however slow the machine is.
#[test]
fn of_two_relays_with_silent_children_the_one_with_more_left_is_in_the_answer() {
    let ways = [(false, false), (false, true), (true, false), (true, true)];
    let cells = SEARCHES.map(|by| ways.map(|way| LOST.map(|lost| (by, way, lost))));
    let cells = cells.as_flattened().as_flattened();
    each_by_its_own_clock(cells, |(by, way, lost)| async move {
        let limits = FanoutLimits {
            shard_timeout: std::time::Duration::from_secs(2),
            ..Default::default()
        };
        let fleet = fleet(limits);
        let wrong = fleet.wrong(by, way, lost, Faults::freeze).await;
        assert!(wrong.is_none(), "{wrong:?}");
    });
}

/// Shard 1 is silent in both copies of its relay, and shard 2 only at the relay that is
/// asked first. The other copies are asked for what they have, not for a whole answer
/// first, so there is one wait at each copy and no more.
#[test]
fn a_shard_silent_in_both_copies_is_waited_for_once_at_each_beside_another_relay() {
    let ways = [(false, false), (false, true), (true, false), (true, true)];
    let cells = SEARCHES.map(|by| ways.map(|way| (by, way)));
    each_by_its_own_clock(cells.as_flattened(), |(by, (stream, heard))| async move {
        let case = format!("{by:?}, stream {stream}, heard {heard}");
        let shard_timeout = std::time::Duration::from_secs(2);
        let fleet = fleet(FanoutLimits {
            shard_timeout,
            ..Default::default()
        });
        let over = fleet.over(stream, true);
        if heard {
            by.ask(&over, &fleet.vectors).await.expect(&case);
        }
        for silent in [
            &fleet.copies[0][1],
            &fleet.copies[1][1],
            &fleet.copies[0][2],
        ] {
            silent.freeze();
        }
        let began = tokio::time::Instant::now();
        let answer = by.ask(&over, &fleet.vectors).await.expect(&case);
        let waited = began.elapsed();
        let without_it = (0..4).chain(8..20).collect::<Vec<u64>>();
        assert_eq!(answer, (without_it, (4, 1)), "{case}");
        // A hybrid's first question goes to both copies at once. The one that is well
        // answers it, and nobody learns that the other is silent.
        let waits = if matches!(by, By::Both) && !heard {
            12
        } else {
            9
        };
        assert!(waited < shard_timeout * waits / 4, "{case}: {waited:?}");
    });
}

/// A Boolean query takes no part of the shards. It asks each copy of a relay once, and
/// is refused when both lack one. The child of the first copy is lost to each of its
/// calls in turn, and the one of the other says nothing.
#[test]
fn a_boolean_query_waits_once_for_each_copy_of_a_relay() {
    let ways = [(false, false), (false, true), (true, false), (true, true)];
    let cells = ways.map(|way| [0, 1, 2, 3].map(|answered| (way, answered)));
    each_by_its_own_clock(
        cells.as_flattened(),
        |((stream, heard), answered)| async move {
            let case = format!("stream {stream}, heard {heard}, after {answered} calls");
            let shard_timeout = std::time::Duration::from_secs(2);
            let fleet = fleet(FanoutLimits {
                shard_timeout,
                ..Default::default()
            });
            let over = fleet.over(stream, false);
            if heard {
                let whole = By::Boolean.ask(&over, &fleet.vectors).await;
                assert_eq!(whole.expect(&case), ((0..20).collect(), (5, 0)), "{case}");
            }
            let late = Code::DeadlineExceeded;
            fleet.copies[0][2].refuse_after("TermStats", answered, late);
            fleet.copies[1][3].freeze();
            let began = tokio::time::Instant::now();
            let answer = By::Boolean.ask(&over, &fleet.vectors).await;
            let waited = began.elapsed();
            assert!(
                answer.is_ok() || waited < shard_timeout,
                "{case}: {waited:?}"
            );
        },
    );
}

/// Each of two relays has a silent child, and neither has a copy. Both say so at the same
/// time, and a search that takes what one says and not the other waits for that again.
#[test]
fn two_relays_that_wait_for_a_silent_child_are_waited_for_together() {
    let cells = SEARCHES.map(|by| [false, true].map(|stream| (by, stream)));
    each_by_its_own_clock(cells.as_flattened(), |(by, stream)| async move {
        let case = format!("{by:?}, stream {stream}");
        let shard_timeout = std::time::Duration::from_secs(2);
        let fleet = fleet(FanoutLimits {
            shard_timeout,
            ..Default::default()
        });
        let over = fleet.over(stream, false).with_replicas(vec![None, None]);
        by.ask(&over, &fleet.vectors).await.expect(&case);
        fleet.copies[0][1].freeze();
        fleet.copies[0][2].freeze();
        let began = tokio::time::Instant::now();
        let answer = by.ask(&over, &fleet.vectors).await.expect(&case);
        let waited = began.elapsed();
        let without_them = (0..4).chain(12..20).collect::<Vec<u64>>();
        assert_eq!(answer, (without_them, (3, 2)), "{case}");
        assert!(waited < shard_timeout, "{case}: {waited:?}");
    });
}

/// Three primaries of five say nothing, their replicas answer, and the answer has to be
/// complete.
#[test]
fn several_silent_primaries_are_waited_for_once_by_a_complete_search() {
    let ways = [(false, false), (false, true), (true, false), (true, true)];
    let cells = SEARCHES.into_iter().chain([By::Boolean, By::Dense]);
    let cells: Vec<_> = cells.flat_map(|by| ways.map(|way| (by, way))).collect();
    each_by_its_own_clock(&cells, |(by, way)| async move {
        let fleet = fleet(FanoutLimits {
            shard_timeout: WAIT,
            ..Default::default()
        });
        fleet.waits_once(by, way, None).await;
        fleet.waits_once(by, way, Some(STALLS)).await;
        for rpc in CALLS {
            if fleet.copies[1][0].calls(rpc) > 0 {
                fleet.waits_once(by, way, Some(rpc)).await;
            }
        }
    });
}

/// The limit of a shard's part of a search.
const WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// In place of a call that a shard doesn't answer: it stops in the middle of its scan.
const STALLS: &str = "stalls";

/// The calls that a search makes to each shard.
const CALLS: [&str; 12] = [
    "GetVectorBackend",
    "TermStats",
    "SearchShard",
    "StreamSearch",
    "Bm25Query",
    "Bm25QueryStream",
    "Bm25Rescore",
    "ShardLegs",
    "BrowseShard",
    "EvaluateBoolean",
    "ExactVectorRescore",
    "FetchValues",
];

impl Fleet {
    /// Three primaries are silent, to all calls or only to `rpc`, or stop as [`STALLS`] says.
    /// The replicas of the other two are silent as well.
    async fn waits_once(&self, by: By, (stream, heard): (bool, bool), rpc: Option<&'static str>) {
        let case = format!("{by:?}, stream {stream}, heard {heard}, {rpc:?}");
        let over = self.over_shards(stream);
        let whole = ((0..20).collect(), (5, 0));
        if heard {
            let answer = by.ask(&over, &self.vectors).await;
            assert_eq!(answer.expect(&case), whole, "{case}");
        }
        for silent in [0, 1, 3].map(|shard| &self.copies[0][shard]) {
            match rpc {
                Some(STALLS) => silent.stall_after_rows(),
                Some(rpc) => silent.hang(rpc),
                None => silent.freeze(),
            }
        }
        // The primaries that answer have silent replicas: they are to be read, not given up
        // with the silent ones.
        for shard in [2, 4] {
            self.copies[1][shard].freeze();
        }
        let began = tokio::time::Instant::now();
        let answer = by.ask(&over, &self.vectors).await;
        let waited = began.elapsed();
        self.copies.iter().flatten().for_each(Faults::heal);
        assert_eq!(answer.expect(&case), whole, "{case}");
        assert!(waited < WAIT * 3 / 2, "{case}: {waited:?}");
    }
}

/// Both copies of a relay lack a shard, and the second only for the call that brings both
/// lists of a hybrid. Each copy is asked once, not again and again until time is over.
#[test]
fn a_copy_that_lacks_a_shard_for_a_hybrids_lists_alone_is_asked_once() {
    let ways = [(false, false), (false, true), (true, false), (true, true)];
    each_by_its_own_clock(&ways, |(stream, heard)| async move {
        let case = format!("stream {stream}, heard {heard}");
        let fleet = fleet(FanoutLimits {
            shard_timeout: WAIT,
            ..Default::default()
        });
        let over = fleet.over(stream, false);
        if heard {
            By::Both.ask(&over, &fleet.vectors).await.expect(&case);
        }
        fleet.copies[0][4].freeze();
        fleet.copies[1][4].hang("ShardLegs");
        let began = tokio::time::Instant::now();
        let answer = By::Both.ask(&over, &fleet.vectors).await.expect(&case);
        let waited = began.elapsed();
        assert_eq!(answer, ((0..16).collect(), (4, 1)), "{case}");
        assert!(waited < WAIT * 9 / 4, "{case}: {waited:?}");
    });
}

/// A child is silent in the relay asked first, and two are in its copy. The first one has
/// more, and scores what it found: there is one wait at each copy, not another at the first.
#[test]
fn a_cascade_keeps_the_part_of_a_relay_that_lacks_a_silent_child() {
    each_by_its_own_clock(&[false, true], |stream| async move {
        let case = format!("stream {stream}");
        let shard_timeout = std::time::Duration::from_secs(2);
        let fleet = fleet(FanoutLimits {
            shard_timeout,
            ..Default::default()
        });
        let over = fleet.over(stream, false);
        By::Cascade.ask(&over, &fleet.vectors).await.expect(&case);
        for silent in [
            &fleet.copies[0][2],
            &fleet.copies[1][3],
            &fleet.copies[1][4],
        ] {
            silent.freeze();
        }
        let began = tokio::time::Instant::now();
        let answer = By::Cascade.ask(&over, &fleet.vectors).await.expect(&case);
        let waited = began.elapsed();
        let without_it = (0..8).chain(12..20).collect::<Vec<u64>>();
        assert_eq!(answer, (without_it, (4, 1)), "{case}");
        assert!(waited < shard_timeout * 9 / 4, "{case}: {waited:?}");
    });
}
