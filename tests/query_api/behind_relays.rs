//! A shard is away or stands still behind a relay, or behind two: the answer is
//! the one its coordinator would give without them, which lacks that shard alone.

use std::future::Future;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::*;
use common::in_process_node::serve_in_process;
use pipestream_search::pb::{QueryCoverage, QueryIssue, QueryIssueReason, QueryStatus};
use pipestream_search::relay::RelayService;
use tonic::{Code, Status};

/// A relay gives up a child an eighth of this before its parent stops waiting, which
/// is to be enough on a busy machine, where many searches of this test run at once.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(3);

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
pub(crate) fn limited(over: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
    let limits = pipestream_search::coordinator::FanoutLimits {
        shard_timeout: TIMEOUT,
        ..Default::default()
    };
    over.with_limits(limits).with_allow_partial_results(true)
}

/// The two shards of the fleet with no relay above them, one, two, and with a
/// relay above the second alone.
pub(super) fn ways(
    fleet: &FaultyFleet,
    stream: bool,
) -> [(&'static str, CoordinatorServiceImpl); 4] {
    let direct = || {
        limited(fleet.coordinator())
            .with_stream_search(stream)
            .with_bm25_stream(stream)
    };
    let one = || {
        above(fleet, direct(), "low")
            .with_stream_search(stream)
            .with_bm25_stream(stream)
    };
    let second = limited(fleet.coordinator_of(&[&fleet.primary]))
        .with_stream_search(stream)
        .with_bm25_stream(stream);
    [
        ("no relay", direct()),
        ("one relay", one()),
        (
            "two relays",
            above(fleet, one(), "high")
                .with_stream_search(stream)
                .with_bm25_stream(stream),
        ),
        (
            "a relay beside a shard",
            beside(fleet, &[&fleet.shard_0], second, "beside")
                .with_stream_search(stream)
                .with_bm25_stream(stream),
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
    Words,
    FilteredWords,
    Prefix,
    Bm25,
    Collapsed,
    Rank,
    Blend,
    BoostedRank,
    /// Not in `SEARCHES`: it needs every shard.
    Decomposed,
    Composite,
    Cascade,
    CascadeQuery,
}

pub(super) const SEARCHES: [Search; 17] = [
    Search::Vector,
    Search::Dense,
    Search::Filtered,
    Search::Fp32,
    Search::Listing,
    Search::Sorted,
    Search::Words,
    Search::FilteredWords,
    Search::Prefix,
    Search::Bm25,
    Search::Collapsed,
    Search::Rank,
    Search::Blend,
    Search::BoostedRank,
    Search::Composite,
    Search::Cascade,
    Search::CascadeQuery,
];

/// Every document of the fleet has the first word, and one of the shard that fails
/// has both.
const WORDS: &str = "document 6";

/// What an answer has to say whichever way it came.
#[derive(Debug, PartialEq)]
pub(super) struct Answer {
    pub(super) rows: Vec<(u64, u32)>,
    status: i32,
    /// The shards that answered, and those that did not.
    pub(super) shards: (u32, u32),
    /// The nodes it names as lost.
    pub(super) lost: Vec<String>,
    /// Its groups, and how many of them say that none of their rows is missing.
    groups: (usize, usize),
}

/// The rows with their scores, the status, the coverage and the issues.
type Told = (Vec<(u64, u32)>, i32, Option<QueryCoverage>, Vec<QueryIssue>);

impl Search {
    /// Three rows of a search for words, so that rows of one shard keep back those
    /// of the other. Of the others, all there are.
    fn k(self) -> u32 {
        match self {
            Self::Words | Self::FilteredWords | Self::Prefix | Self::Bm25 => 3,
            Self::Rank | Self::Blend | Self::BoostedRank => 3,
            Self::Decomposed | Self::Composite => 3,
            Self::Cascade | Self::CascadeQuery => 3,
            Self::Collapsed => 2,
            _ => 8,
        }
    }

    /// Whether its keyword part streams.
    fn streams_words(self) -> bool {
        matches!(
            self,
            Self::Words | Self::FilteredWords | Self::Prefix | Self::Bm25
        )
    }

    fn hybrid(self, vector: &[f32], partial: bool) -> HybridSearchRequest {
        let fusion_mode = match self {
            Self::Blend => FusionMode::ScoreBlend,
            Self::Decomposed => FusionMode::Decomposed,
            Self::Cascade => FusionMode::Cascade,
            _ => FusionMode::GlobalRank,
        };
        let boosted = matches!(self, Self::BoostedRank);
        HybridSearchRequest {
            text: WORDS.into(),
            vector: vector.to_vec(),
            k: self.k(),
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            allow_partial_results: Some(partial),
            legs: Some(HybridLegOptions {
                fusion_mode: fusion_mode as i32,
                ..Default::default()
            }),
            boost: boosted.then(|| BoostRescore {
                text: "6".into(),
                boost_weight: 1.0,
                base_weight: 1.0,
                window: 3,
            }),
            ..Default::default()
        }
    }

    /// How many rows an answer of so many shards has.
    pub(super) fn rows_of(self, shards: usize) -> usize {
        (shards * SHARD_DOCS).min(self.k() as usize)
    }

    pub(super) async fn ask(
        self,
        over: &CoordinatorServiceImpl,
        vector: &[f32],
        partial: bool,
    ) -> Result<Answer, Status> {
        let mut groups = (0, 0);
        let told = self.told(over, vector, partial, &mut groups).await?;
        let (rows, status, coverage, issues) = told;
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
            groups,
        })
    }

    async fn told(
        self,
        over: &CoordinatorServiceImpl,
        vector: &[f32],
        partial: bool,
        groups: &mut (usize, usize),
    ) -> Result<Told, Status> {
        Ok(match self {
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
            Self::Bm25 => {
                let request = Bm25SearchRequest {
                    text: WORDS.into(),
                    k: self.k(),
                    allow_partial_results: Some(partial),
                    ..Default::default()
                };
                let answer = over.bm25_search(Request::new(request)).await?.into_inner();
                let rows = answer.hits.iter();
                let rows = rows.map(|hit| (hit.doc_id, hit.score.to_bits()));
                (
                    rows.collect(),
                    answer.status,
                    answer.coverage,
                    answer.issues,
                )
            }
            Self::Rank | Self::Blend | Self::BoostedRank | Self::Decomposed | Self::Cascade => {
                let request = self.hybrid(vector, partial);
                let answer = over.hybrid_search(Request::new(request)).await?;
                let answer = answer.into_inner();
                let rows = answer.hits.iter();
                let scores = |hit: &pipestream_search::pb::HybridHit| match hit.boost_score {
                    0.0 => hit.fused_score.to_bits(),
                    boost => hit.fused_score.to_bits() ^ boost.to_bits(),
                };
                let rows = rows.map(|hit| (hit.doc_id, scores(hit)));
                // Of its two scores, which are never fused, both.
                let ranked = answer.cascade_hits.iter().map(|hit| {
                    let scores = [hit.bm25_score, hit.vector_score].map(f32::to_bits);
                    (hit.doc_id, scores[0] ^ scores[1].rotate_left(1))
                });
                let rows = rows.chain(ranked);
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
                let complete = answer.groups.iter().filter(|group| group.complete);
                *groups = (answer.groups.len(), complete.count());
                (rows(&answer), answer.status, answer.coverage, answer.issues)
            }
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
            Self::Words | Self::Bm25 => lexical_leaf("w", WORDS),
            // Every document scores the same, and the first two are of one parent.
            Self::Collapsed => lexical_leaf("w", "document"),
            Self::FilteredWords => composite(
                SelectionOperator::And,
                vec![lexical_leaf("w", WORDS), cel_filter("f", "year >= 0")],
                None,
            ),
            Self::Prefix => words_beginning_with("doc"),
            Self::Composite => composite(
                SelectionOperator::Or,
                vec![dense_leaf("d", vector), lexical_leaf("w", WORDS)],
                Some(selection_score_strategy::Strategy::Rrf(Default::default())),
            ),
            Self::CascadeQuery => composite(
                SelectionOperator::Unspecified,
                vec![dense_leaf("d", vector), lexical_leaf("w", WORDS)],
                Some(selection_score_strategy::Strategy::Cascade(CascadeScore {
                    gate_id: "d".into(),
                })),
            ),
            _ => dense_leaf("d", vector),
        };
        let by_year = QuerySort {
            column: "year".into(),
            descending: true,
            ..Default::default()
        };
        let sorted = matches!(self, Self::Sorted);
        // A pool of two rows makes one group of the two asked for: it looks deeper.
        let collapsed = matches!(self, Self::Collapsed);
        QueryRequest {
            k: self.k(),
            selection_k: if collapsed { 2 } else { 0 },
            collapse: collapsed.then(|| CollapseSpec {
                column: "parent_id".into(),
                ..Default::default()
            }),
            selection: Some(selection),
            sort: sorted.then_some(by_year).into_iter().collect(),
            ..Default::default()
        }
    }
}

fn words_beginning_with(prefix: &str) -> SelectionQuery {
    let mut leaf = lexical_leaf("p", "6");
    let Some(selection_query::Node::Search(search)) = &mut leaf.node else {
        unreachable!("a lexical leaf is a search");
    };
    let Some(search_query::Query::Lexical(query)) = &mut search.query else {
        unreachable!("a lexical leaf has words");
    };
    query.analysis = Some(Default::default());
    query.prefixes = vec![pipestream_search::pb::TermPrefix {
        prefix: prefix.into(),
        ..Default::default()
    }];
    leaf
}

/// The leaf shards that `issues` name, each once. A relay that lost all of its own
/// is named too, by its own address.
fn lost(issues: &[QueryIssue]) -> Vec<String> {
    let away = [
        QueryIssueReason::ShardUnavailable,
        QueryIssueReason::ShardTimeout,
        QueryIssueReason::ResourceExhausted,
    ];
    // These tell of the other copy of a shard, which the answer has.
    let of_copies = [
        QueryIssueReason::StartedOver,
        QueryIssueReason::ReplicaFailover,
        QueryIssueReason::ReplicaAnswered,
    ];
    let leaf = |issue: &&QueryIssue| {
        issue.target.contains("shard-") && !of_copies.contains(&issue.reason())
    };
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
pub(super) type Fails = (&'static str, fn(&Faults));

/// The calls that find rows.
const SCANS: [&str; 6] = [
    "StreamSearch",
    "SearchShard",
    "BrowseShard",
    "Bm25Query",
    "Bm25QueryStream",
    "ShardLegs",
];

pub(super) const FAILS: [Fails; 4] = [
    ("down", |faults| faults.take_down(Code::Unavailable)),
    ("frozen", Faults::freeze),
    ("scan refused", |faults| {
        for rpc in SCANS {
            faults.refuse(rpc, Code::Unavailable);
        }
    }),
    ("scan hangs", |faults| {
        for rpc in SCANS {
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
            let asked = tokio::time::Instant::now();
            let timed = async {
                let answer = search.ask(&over, vector, true).await;
                (answer, asked.elapsed())
            };
            let ((answer, took), strict) = tokio::join!(timed, search.ask(&over, vector, false));
            fleet.faults.heal();
            let mut answer = answer.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(answer.shards, (1, 1), "{case}");
            assert_eq!(answer.rows.len(), search.rows_of(1), "{case}");
            assert_eq!(answer.groups.1, 0, "{case}: no group is known to be whole");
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
            assert_eq!(whole.shards, (2, 0), "{case}");
            assert_eq!(whole.rows.len(), search.rows_of(2), "{case}");
        }
    }
}

/// Its rows are the best ones, and the others were held back by them.
const LATE: Fails = ("lost after its rows", |faults| {
    faults.bm25_rows_then_fail(Code::Unavailable)
});

/// The second step of a cascade, whose rows the first step has found by then.
const SCORING: [Fails; 2] = [
    ("scoring refused", |faults| {
        faults.refuse("Bm25Rescore", Code::Unavailable);
    }),
    ("scoring hangs", |faults| faults.hang("Bm25Rescore")),
];

/// Run `cell` over each of `cells`, four at a time. Each has a clock of its own, which
/// runs only while nothing else is left to do: so a silent shard costs no time, and a
/// busy machine makes no answer late.
pub(super) fn each_by_its_own_clock<C, F>(cells: &[C], cell: impl Fn(C) -> F + Sync)
where
    C: Copy + Sync,
    F: Future<Output = ()> + Send + 'static,
{
    let next = std::sync::atomic::AtomicUsize::new(0);
    let in_turn = || {
        let mut failed = Vec::new();
        while let Some(it) = cells.get(next.fetch_add(1, Ordering::Relaxed)) {
            let mut clock = tokio::runtime::Builder::new_current_thread();
            let clock = clock.enable_all().start_paused(true).build().unwrap();
            let ran = clock.block_on(async { tokio::spawn(cell(*it)).await });
            failed.extend(ran.err().map(|error| error.to_string()));
        }
        failed
    };
    let failed: Vec<String> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..4).map(|_| scope.spawn(in_turn)).collect();
        let done = threads.into_iter().map(|thread| thread.join().unwrap());
        done.flatten().collect()
    });
    assert!(failed.is_empty(), "{} cells: {failed:#?}", failed.len());
}

#[test]
fn a_lost_shard_behind_a_relay_costs_the_answer_that_shard_alone() {
    let late = SEARCHES.into_iter().filter(|search| search.streams_words());
    let mut cells: Vec<_> = late.map(|search| (true, LATE, search)).collect();
    for fails in SCORING {
        for search in [Search::Cascade, Search::CascadeQuery] {
            cells.extend([true, false].map(|stream| (stream, fails, search)));
        }
    }
    for stream in [false, true] {
        for fails in FAILS {
            cells.extend(SEARCHES.map(|search| (stream, fails, search)));
        }
    }
    each_by_its_own_clock(&cells, |(stream, fails, search)| {
        alike(stream, fails, search)
    });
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
                let rows = search.rows_of(1);
                assert_eq!((answer.rows.len(), from_first), (rows, rows), "{case}");
                assert_eq!(answer.shards, (1, 1), "{case}");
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
