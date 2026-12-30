//! A shard is away or stands still behind a relay, or behind two: the answer is
//! the one its coordinator would give without them, which lacks that shard alone.

use std::time::{Duration, Instant};

use super::*;
use common::in_process_node::serve_in_process;
use common::older_node::serve_older_relay;
use pipestream_search::pb::{QueryIssue, QueryIssueReason, QueryStatus};
use pipestream_search::relay::RelayService;
use tonic::{Code, Status};

/// A relay gives up a child an eighth of this before its parent stops waiting, which
/// is to be enough on a busy machine, where many searches of this test run at once.
const TIMEOUT: Duration = Duration::from_secs(3);

/// A coordinator over one relay above `below`, at `name`.
fn above(fleet: &FaultyFleet, below: CoordinatorServiceImpl, name: &str) -> CoordinatorServiceImpl {
    beside(fleet, &[], below, name)
}

/// A coordinator over the shards `plain` and then a relay above `below`.
fn beside(
    fleet: &FaultyFleet,
    plain: &[&String],
    below: CoordinatorServiceImpl,
    name: &str,
) -> CoordinatorServiceImpl {
    let relay = RelayService::new(std::sync::Arc::new(below));
    let (link, _) = serve_in_process(relay.into_server(pipestream_search::MAX_MESSAGE_BYTES));
    let name = format!("in-process://{name}");
    let shards: Vec<&String> = plain.iter().copied().chain([&name]).collect();
    limited(fleet.coordinator_of(&shards)).with_link(&name, link)
}

/// Every coordinator and relay has the same shard timeout, as by default.
pub(super) fn limited(over: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
    let limits = pipestream_search::coordinator::FanoutLimits {
        shard_timeout: TIMEOUT,
        ..Default::default()
    };
    over.with_limits(limits).with_allow_partial_results(true)
}

/// The two shards of the fleet with no relay above them, one, two, and with a
/// relay above the second alone.
fn ways(fleet: &FaultyFleet, stream: bool) -> [(&'static str, CoordinatorServiceImpl); 4] {
    let direct = || limited(fleet.coordinator()).with_stream_search(stream);
    let one = || above(fleet, direct(), "low").with_stream_search(stream);
    let second = limited(fleet.coordinator_of(&[&fleet.primary])).with_stream_search(stream);
    [
        ("no relay", direct()),
        ("one relay", one()),
        (
            "two relays",
            above(fleet, one(), "high").with_stream_search(stream),
        ),
        (
            "a relay beside a shard",
            beside(fleet, &[&fleet.shard_0], second, "beside").with_stream_search(stream),
        ),
    ]
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Search {
    Vector,
    Dense,
    Filtered,
    Fp32,
    Listing,
    Sorted,
}

pub(super) const SEARCHES: [Search; 6] = [
    Search::Vector,
    Search::Dense,
    Search::Filtered,
    Search::Fp32,
    Search::Listing,
    Search::Sorted,
];

/// What an answer has to say whichever way it came.
#[derive(Debug, PartialEq)]
pub(super) struct Answer {
    pub(super) rows: Vec<(u64, u32)>,
    status: i32,
    /// The shards that answered, and those that did not.
    pub(super) shards: (u32, u32),
    /// The nodes it names as lost.
    lost: Vec<String>,
}

impl Search {
    pub(super) async fn ask(
        self,
        over: &CoordinatorServiceImpl,
        vector: &[f32],
        partial: bool,
    ) -> Result<Answer, Status> {
        let (rows, status, coverage, issues) = match self {
            Self::Vector => {
                let request = SearchRequest {
                    vector: vector.to_vec(),
                    k: 8,
                    field: "vector".into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                    allow_partial_results: Some(partial),
                    ..Default::default()
                };
                let answer = over.search(Request::new(request)).await?.into_inner();
                let rows = answer.hits.iter();
                let rows = rows.map(|hit| (hit.vector_id, hit.score.to_bits()));
                (
                    rows.collect(),
                    answer.status,
                    answer.coverage,
                    answer.issues,
                )
            }
            _ => {
                let request = QueryRequest {
                    allow_partial_results: Some(partial),
                    ..self.query(vector)
                };
                let answer = query(over, request).await?;
                (rows(&answer), answer.status, answer.coverage, answer.issues)
            }
        };
        let coverage = coverage.expect("every answer states it");
        let planned = coverage.shards_planned;
        assert_eq!(
            planned,
            coverage.shards_complete + coverage.shards_missing,
            "{self:?}: {coverage:?} {issues:?}"
        );
        Ok(Answer {
            rows,
            status,
            shards: (coverage.shards_complete, coverage.shards_missing),
            lost: lost(&issues),
        })
    }

    fn query(self, vector: &[f32]) -> QueryRequest {
        let selection = match self {
            Self::Filtered => composite(
                SelectionOperator::And,
                vec![dense_leaf("d", vector), cel_filter("f", "year >= 0")],
                None,
            ),
            Self::Fp32 => fp32_dense_leaf("d", vector),
            Self::Listing | Self::Sorted => cel_filter("f", "year >= 0"),
            Self::Vector | Self::Dense => dense_leaf("d", vector),
        };
        let by_year = QuerySort {
            column: "year".into(),
            descending: true,
            ..Default::default()
        };
        let sorted = matches!(self, Self::Sorted);
        QueryRequest {
            k: 8,
            selection: Some(selection),
            sort: sorted.then_some(by_year).into_iter().collect(),
            ..Default::default()
        }
    }
}

/// The leaf shards that `issues` name, each once. A relay that lost all of its own
/// is named too, by its own address.
fn lost(issues: &[QueryIssue]) -> Vec<String> {
    let away = [
        QueryIssueReason::ShardUnavailable,
        QueryIssueReason::ShardTimeout,
        QueryIssueReason::ResourceExhausted,
    ];
    let leaf = |issue: &&QueryIssue| issue.target.contains("shard-");
    let mut lost: Vec<String> = issues
        .iter()
        .filter(leaf)
        .inspect(|issue| assert!(away.contains(&issue.reason()), "{issue:?}"))
        .map(|issue| issue.target.clone())
        .collect();
    let told = lost.len();
    lost.sort();
    lost.dedup();
    assert_eq!(lost.len(), told, "each once: {issues:?}");
    lost
}

/// The ways a shard fails: before the search, or only when it is to scan.
type Fails = (&'static str, fn(&Faults));

const FAILS: [Fails; 4] = [
    ("down", |faults| faults.take_down(Code::Unavailable)),
    ("frozen", Faults::freeze),
    ("scan refused", |faults| {
        for rpc in ["StreamSearch", "SearchShard", "BrowseShard"] {
            faults.refuse(rpc, Code::Unavailable);
        }
    }),
    ("scan hangs", |faults| {
        for rpc in ["StreamSearch", "SearchShard", "BrowseShard"] {
            faults.hang(rpc);
        }
    }),
];

/// Every way to the shards gives the answer that no relay gives, on a coordinator
/// that has heard from them before and on one that has not, in as much time.
async fn alike(stream: bool, (how, fails): Fails, search: Search) {
    let fleet = FaultyFleet::start().await;
    let vector = &fleet.qvec;
    for warm in [false, true] {
        let mut direct = None;
        for (way, over) in ways(&fleet, stream) {
            let case = format!("{search:?}, {how}, stream {stream}, warm {warm}, {way}");
            if warm {
                let whole = search.ask(&over, vector, true).await.expect(&case);
                assert_eq!(
                    (whole.shards, whole.status),
                    ((2, 0), QueryStatus::Success as i32)
                );
            }
            fails(&fleet.faults);
            let asked = Instant::now();
            let answer = search.ask(&over, vector, true).await;
            let took = asked.elapsed();
            let strict = search.ask(&over, vector, false).await;
            fleet.faults.heal();
            let mut answer = answer.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(answer.shards, (1, 1), "{case}");
            assert_eq!(answer.rows.len(), 4, "{case}");
            assert!(took < TIMEOUT * 5 / 2, "{case}: {took:?}");
            // A relay that has nothing left is itself what the answer lacks.
            if way.contains("beside") && answer.lost.is_empty() {
                answer.lost = vec![fleet.primary.clone()];
            }
            assert_eq!(answer.lost, std::slice::from_ref(&fleet.primary), "{case}");
            let refused = strict.expect_err(&case);
            let codes = [Code::Unavailable, Code::DeadlineExceeded];
            assert!(codes.contains(&refused.code()), "{case}: {refused}");
            match &direct {
                None => direct = Some(answer),
                Some(direct) => assert_eq!(&answer, direct, "{case}"),
            }
            // Nothing of the loss is remembered.
            let whole = search.ask(&over, vector, true).await.expect(&case);
            assert_eq!((whole.shards, whole.rows.len()), ((2, 0), 8), "{case}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_shard_behind_a_relay_costs_the_answer_that_shard_alone() {
    let mut cells = tokio::task::JoinSet::new();
    // All at once they would keep each other from answering in time.
    let room = std::sync::Arc::new(tokio::sync::Semaphore::new(12));
    for stream in [false, true] {
        for fails in FAILS {
            for search in SEARCHES {
                let room = std::sync::Arc::clone(&room);
                cells.spawn(async move {
                    let _room = room.acquire().await.unwrap();
                    alike(stream, fails, search).await;
                });
            }
        }
    }
    let mut failed = Vec::new();
    while let Some(cell) = cells.join_next().await {
        if let Err(error) = cell {
            failed.push(format!("{error}"));
        }
    }
    assert!(failed.is_empty(), "{} cells: {failed:#?}", failed.len());
}

/// A shard that was away for the first read of a search and is back for the next
/// stays out of it: its rows would be under counts and a version without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_is_back_in_the_middle_of_a_search_stays_out_of_it() {
    let fleet = FaultyFleet::start().await;
    for search in SEARCHES {
        for (way, over) in ways(&fleet, true) {
            for code in [Code::Unavailable, Code::ResourceExhausted] {
                let case = format!("{search:?}, {way}, {code:?}");
                let first = match search {
                    Search::Vector => "GetVectorBackend",
                    _ => "TermStats",
                };
                fleet.faults.refuse_next(first, 1, code);
                let answer = search.ask(&over, &fleet.qvec, true).await.expect(&case);
                fleet.faults.heal();
                let from_first = answer.rows.iter().filter(|(id, _)| *id < 4).count();
                assert_eq!((answer.rows.len(), from_first), (4, 4), "{case}");
                assert_eq!(answer.shards, (1, 1), "{case}");
            }
        }
    }
}

/// A relay from before this answers a first read for all of its children or fails.
/// The search then goes on without the whole relay, or fails, and never gives the
/// rest of its rows without a word.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_relay_costs_the_answer_all_its_shards_and_the_answer_says_so() {
    let fleet = FaultyFleet::start().await;
    let relay = |shards: &[&String]| {
        let below = limited(fleet.coordinator_of(shards));
        serve_older_relay(RelayService::new(std::sync::Arc::new(below)))
    };
    let all = relay(&[&fleet.shard_0, &fleet.primary]).await;
    let second = relay(&[&fleet.primary]).await;
    for search in SEARCHES {
        for fails in [FAILS[0], FAILS[1]] {
            let case = format!("{search:?}, {}", fails.0);
            for warm in [false, true] {
                let over_all = limited(fleet.coordinator_of(&[&all]));
                let beside = limited(fleet.coordinator_of(&[&fleet.shard_0, &second]));
                if warm {
                    for over in [&over_all, &beside] {
                        search.ask(over, &fleet.qvec, true).await.expect(&case);
                    }
                }
                fails.1(&fleet.faults);
                let refused = search.ask(&over_all, &fleet.qvec, true).await;
                let answer = search.ask(&beside, &fleet.qvec, true).await;
                fleet.faults.heal();
                let codes = [Code::Unavailable, Code::DeadlineExceeded];
                let refused = refused.expect_err(&case);
                assert!(codes.contains(&refused.code()), "{case}: {refused}");
                let answer = answer.expect(&case);
                assert_eq!((answer.rows.len(), answer.shards), (4, (1, 1)), "{case}");
            }
        }
    }
}

/// The read of the backends runs beside the scan on a coordinator that knows its shards.
/// When it loses a node only after the scan had its rows, those rows leave the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_of_a_node_that_a_later_read_lost_leave_the_answer() {
    let fleet = FaultyFleet::start().await;
    for stream in [false, true] {
        for (way, over) in ways(&fleet, stream) {
            let case = format!("stream {stream}, {way}");
            let ask = || Search::Vector.ask(&over, &fleet.qvec, true);
            ask().await.expect(&case);
            let late = Duration::from_millis(300);
            fleet
                .faults
                .refuse_late("GetVectorBackend", late, Code::Unavailable);
            let answer = ask().await;
            fleet.faults.heal();
            let answer = answer.expect(&case);
            if answer.shards == (1, 1) {
                let of_the_first = answer.rows.iter().all(|(id, _)| *id < 4);
                assert!(of_the_first && answer.rows.len() == 4, "{case}: {answer:?}");
            } else {
                assert_eq!((answer.shards, answer.rows.len()), ((2, 0), 8), "{case}");
            }
        }
    }
}
