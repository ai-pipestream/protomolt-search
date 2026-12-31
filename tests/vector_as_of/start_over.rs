//! A shard's primary dies or stands still in the middle of a search, and its
//! replica holds the same rows: the search starts over there, once.

use std::time::{Duration, Instant};

use QueryIssueReason::{ReplicaFailover, ShardTimeout, ShardUnavailable, StartedOver};

use super::boolean::{of_beginnings, of_clauses};
use super::documents::{of_groups, of_whole_documents};
use super::hybrid::{cold_over, hybrid};
use super::queries::of_text;
use super::*;

const PRIMARY: &str = "in-process://a";
pub(super) const REPLICA: &str = "in-process://replica";

/// One request of the three routes that start over.
#[derive(Clone)]
pub(super) enum Search {
    Text(Box<Bm25SearchRequest>),
    Hybrid(Box<HybridSearchRequest>),
    Query(Box<QueryRequest>),
}

/// What of an answer has to be the same whichever copies it was read from.
#[derive(Debug)]
pub(super) struct Found {
    pub(super) rows: String,
    pub(super) issues: Vec<QueryIssue>,
    pub(super) coverage: QueryCoverage,
}

impl Found {
    fn reasons(&self) -> Vec<QueryIssueReason> {
        self.issues.iter().map(QueryIssue::reason).collect()
    }

    pub(super) fn started_over(&self) -> bool {
        self.reasons().contains(&StartedOver)
    }

    pub(super) fn lacks_a_shard(&self) -> bool {
        self.coverage.shards_complete < self.coverage.shards_planned
    }
}

impl Search {
    /// The request with these terms: whether a partial answer will do, and how
    /// long one shard and the whole search may take.
    pub(super) fn under(mut self, partial: bool, shard: Duration, whole: Duration) -> Self {
        macro_rules! set {
            ($request:expr) => {{
                $request.allow_partial_results = Some(partial);
                $request.shard_timeout_ms = Some(shard.as_millis() as u32);
                $request.query_timeout_ms = Some(whole.as_millis() as u32);
            }};
        }
        match &mut self {
            Self::Text(request) => set!(request),
            Self::Hybrid(request) => set!(request),
            Self::Query(request) => set!(request),
        }
        self
    }

    pub(super) async fn ask(&self, over: &CoordinatorServiceImpl) -> Result<Found, Status> {
        macro_rules! found {
            ($answer:expr, $($rows:ident),+) => {{
                let answer = $answer.await?.into_inner();
                Found {
                    rows: format!("{:?}", ($(&answer.$rows),+)),
                    coverage: answer.coverage.expect("every answer states it"),
                    issues: answer.issues,
                }
            }};
        }
        Ok(match self.clone() {
            Self::Text(request) => {
                let answer = over.bm25_search(Request::new(*request));
                found!(answer, hits, prefix_expansions)
            }
            Self::Hybrid(request) => {
                let answer = over.hybrid_search(Request::new(*request));
                found!(answer, hits, cascade_hits)
            }
            Self::Query(request) => {
                let answer = over.query(Request::new(*request));
                found!(answer, hits, groups, aggregate)
            }
        })
    }
}

fn text(beginnings: bool) -> Search {
    let prefix = TermPrefix {
        prefix: "7".into(),
        max_expansions: 50,
    };
    Search::Text(Box::new(Bm25SearchRequest {
        text: "row 5".into(),
        k: K,
        analysis: Some(body_spec()),
        prefixes: beginnings.then_some(prefix).into_iter().collect(),
        ..Default::default()
    }))
}

pub(super) fn searches() -> Vec<(String, Search)> {
    let modes = [
        FusionMode::GlobalRank,
        FusionMode::ScoreBlend,
        FusionMode::TwoLevel,
        FusionMode::Decomposed,
        FusionMode::Cascade,
    ];
    let hybrids = modes.map(|mode| {
        let search = Search::Hybrid(Box::new(hybrid(mode)));
        (format!("hybrid, {mode:?}"), search)
    });
    let queries = queries().into_iter().chain(of_text()).chain(of_clauses());
    let queries = queries.chain(of_beginnings()).chain(of_groups());
    let queries = queries.chain(of_whole_documents());
    let queries = queries.map(|(name, query)| (name.to_string(), Search::Query(Box::new(query))));
    [("words", false), ("beginnings", true)]
        .map(|(name, beginnings)| (name.to_string(), text(beginnings)))
        .into_iter()
        .chain(hybrids)
        .chain(queries)
        .collect()
}

/// `fleet`, with `replica` holding a second copy of its first shard.
fn replicated(fleet: &Fleet, replica: &NodeLink) -> CoordinatorServiceImpl {
    cold_over(&fleet.links, false)
        .with_link(REPLICA, replica.clone())
        .with_replicas(vec![Some(REPLICA.into()), None])
}

const SOON: Duration = Duration::from_millis(500);
pub(super) const LONG: Duration = Duration::from_secs(60);

/// The primary fails before each of `searches`, and after each call of it in
/// turn. Every answer is the whole one, whether or not a partial one would have
/// done, and it says that another copy was read.
async fn whole_wherever_it_fails(
    searches: Vec<(String, Search)>,
    fails: fn(&Faults),
    shard_timeout: Duration,
    partial: bool,
) {
    let (fleet, other) = (fleet().await, fleet().await);
    for (name, search) in searches {
        let whole = search.clone().under(partial, LONG, LONG);
        let whole = whole.ask(&replicated(&fleet, &other.links[0])).await;
        let whole = whole.expect(&name);
        let search = search.under(partial, shard_timeout, LONG);
        assert!(whole.issues.is_empty(), "{name}: {:?}", whole.issues);
        let (mut started_over, mut last) = (0, false);
        for passed in 0.. {
            let case = format!("{name}, partial {partial}, after {passed} calls");
            let service = replicated(&fleet, &other.links[0]);
            let faults = fleet.faults[0].clone();
            match passed {
                0 => fails(&faults),
                _ => {
                    let work = async move { fails(&faults) };
                    fleet.faults[0].change_after_any(passed - 1, work);
                }
            }
            let found = search.ask(&service).await;
            let failed = fleet.faults[0].changed();
            fleet.faults[0].heal();
            if !failed {
                fleet.faults[0].change_after_any(0, async {});
                break;
            }
            let found = found.expect(&case);
            assert_eq!(found.rows, whole.rows, "{case}");
            assert!(!found.lacks_a_shard(), "{case}: {:?}", found.coverage);
            // The call before which the shard fails still gets through, so
            // nothing is lost when it is the last.
            last |= found.issues.is_empty();
            if last {
                assert!(found.issues.is_empty(), "{case}");
                continue;
            }
            let told = found.reasons();
            assert!(told.contains(&ReplicaFailover), "{case}: {told:?}");
            for issue in &found.issues {
                assert_eq!((issue.shard, &issue.target[..]), (Some(0), PRIMARY));
            }
            started_over += usize::from(found.started_over());
        }
        assert!(started_over > 0, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_search_whose_primary_goes_down_is_answered_whole_by_the_replica() {
    let down = |faults: &Faults| faults.take_down(tonic::Code::Unavailable);
    tokio::join!(
        whole_wherever_it_fails(searches(), down, LONG, false),
        whole_wherever_it_fails(searches(), down, LONG, true),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_search_whose_primary_stands_still_is_answered_whole_by_the_replica() {
    // Each failure costs the shard timeout, so these are of one kind each.
    let kinds = [
        "words",
        "beginnings",
        "hybrid, Decomposed",
        "hybrid, Cascade",
        "quantized",
        "text, with values and facets",
    ];
    let some = || {
        let mut some = searches();
        some.retain(|(name, _)| kinds.contains(&&name[..]));
        some
    };
    tokio::join!(
        whole_wherever_it_fails(some(), Faults::freeze, SOON, false),
        whole_wherever_it_fails(some(), Faults::freeze, SOON, true),
    );
}

fn one_of_each() -> [(&'static str, Search); 3] {
    let query = queries().remove(0).1;
    [
        ("text", text(false)),
        (
            "hybrid",
            Search::Hybrid(Box::new(hybrid(FusionMode::GlobalRank))),
        ),
        ("query", Search::Query(Box::new(query))),
    ]
}

/// The primary fails for every call after its first, and the replica from the
/// start. Whoever accepts a partial answer gets the first run's, in time also
/// when both stand still, and is told that a second run was tried.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_that_fails_on_both_copies_ends_as_its_first_run_did() {
    let (fleet, other) = (fleet().await, fleet().await);
    let down: fn(&Faults) = |faults| faults.take_down(tonic::Code::Unavailable);
    let whole = Duration::from_secs(2);
    for (name, search) in one_of_each() {
        for (fails, partial) in [
            (down, false),
            (down, true),
            (Faults::freeze, false),
            (Faults::freeze, true),
        ] {
            let service = replicated(&fleet, &other.links[0]);
            let search = search.clone().under(partial, whole * 2, whole);
            let faults = fleet.faults[0].clone();
            fleet.faults[0].change_after_any(0, async move { fails(&faults) });
            fails(&other.faults[0]);
            // The primary may go away under the very first call. Then that call
            // asks the replica, and no copy is left to start over on.
            let both_failed = |told: &str| told.contains("primary failed");
            let asked = Instant::now();
            let found = search.ask(&service).await;
            assert!(asked.elapsed() < whole * 11 / 10, "{name}");
            fleet.faults[0].heal();
            other.faults[0].heal();
            match found {
                Ok(found) => {
                    assert!(partial && found.lacks_a_shard(), "{name}: {found:?}");
                    let told = found.reasons();
                    let both = found.issues.iter().any(|it| both_failed(&it.detail));
                    assert!(found.started_over() || both, "{name}: {found:?}");
                    let lost = [ShardUnavailable, ShardTimeout];
                    assert!(lost.iter().any(|it| told.contains(it)), "{name}: {told:?}");
                }
                Err(error) => {
                    assert!(!partial, "{name}: {error}");
                    let codes = [tonic::Code::Unavailable, tonic::Code::DeadlineExceeded];
                    assert!(codes.contains(&error.code()), "{name}: {error}");
                    let told = error.message();
                    let over = told.contains("started over") || both_failed(told);
                    assert!(over, "{name}: {error}");
                }
            }
        }
    }
}

/// A shard that refuses the request has not failed, and one without a replica
/// has no other copy: both end the search at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_search_and_one_without_another_copy_run_once() {
    for (name, search) in one_of_each() {
        let search = search.under(false, LONG, LONG);
        for (code, replica) in [
            (tonic::Code::InvalidArgument, true),
            (tonic::Code::PermissionDenied, true),
            (tonic::Code::Unavailable, false),
        ] {
            let (fleet, other) = (fleet().await, fleet().await);
            let service = match replica {
                true => replicated(&fleet, &other.links[0]),
                false => cold_over(&fleet.links, false),
            };
            let faults = fleet.faults[0].clone();
            fleet.faults[0].change_after_any(0, async move { faults.take_down(code) });
            // A second run would be answered by the replica, or fail and say so.
            let refused = search.ask(&service).await.unwrap_err();
            assert_eq!(refused.code(), code, "{name}: {refused}");
            assert!(!refused.message().contains("started over"), "{name}");
        }
    }
}

/// The replica of the first shard answers from the start. The other shard has none,
/// and ends the search: a second run would read the very same copies.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_ends_with_the_shard_that_has_no_other_copy() {
    let (fleet, other) = (fleet().await, fleet().await);
    fleet.faults[0].take_down(tonic::Code::Unavailable);
    let mut searches = searches();
    searches.retain(|(_, search)| matches!(search, Search::Query(_)));
    for (name, search) in searches {
        let search = search.under(false, SOON, LONG);
        let service = || replicated(&fleet, &other.links[0]);
        let whole = search.ask(&service()).await.expect(&name);
        assert_eq!(whole.reasons(), [ReplicaFailover], "{name}");
        // Busy, from the start or later, and standing still.
        for passed in [Some(0), Some(1), Some(2), None] {
            let (faults, case) = (&fleet.faults[1], format!("{name}, {passed:?}"));
            let refuses = faults.clone();
            let busy = async move { refuses.take_down(tonic::Code::ResourceExhausted) };
            match passed {
                Some(passed) => faults.change_after_any(passed, busy),
                None => faults.freeze(),
            }
            let asked = Instant::now();
            let found = search.ask(&service()).await;
            let (took, failed) = (asked.elapsed(), passed.is_none() || faults.changed());
            faults.heal();
            faults.change_after_any(0, async {});
            assert!(took < SOON * 2, "{case}: {took:?}");
            match found {
                Err(refused) => assert!(!refused.message().contains("started over"), "{refused}"),
                // The last call before the fault was the last of the search.
                Ok(found) => assert!(passed > Some(0) && !found.started_over(), "{case}"),
            }
            assert!(failed || passed > Some(0), "{case}");
        }
    }
}

/// A stream that has shown rows is not started over: its rows would change
/// copies without a word. One that has shown none is.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_starts_over_only_before_it_has_shown_rows() {
    let (fleet, other) = (fleet().await, fleet().await);
    let (_, query) = queries().remove(0);
    let query = QueryRequest {
        allow_partial_results: Some(false),
        ..query
    };
    let service = || replicated(&fleet, &other.links[0]);
    let whole = ask(&service(), query.clone(), true).await.unwrap();
    let mut outcomes = Vec::new();
    for passed in 0..4 {
        let faults = fleet.faults[0].clone();
        let down = async move { faults.take_down(tonic::Code::Unavailable) };
        fleet.faults[0].change_after_any(passed, down);
        let answer = ask(&service(), query.clone(), true).await;
        fleet.faults[0].heal();
        if let Ok((rows, _)) = &answer {
            assert_eq!(*rows, whole.0, "after call {passed}");
        }
        outcomes.push(answer.map(|_| ()).map_err(|error| error.code()));
    }
    assert_eq!(outcomes[0], Ok(()), "it had nothing to show yet");
    assert!(
        outcomes.contains(&Err(tonic::Code::Unavailable)),
        "it had rows out: {outcomes:?}"
    );
}

/// Only the first shard has the column `only`. When its primary fails, the other
/// shard alone would call the column misspelled, also where a partial answer will do.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_of_the_failed_copy_is_found_on_the_other() {
    let with_column = || async {
        let node = node_with(0, None, &["size", "only"]).await;
        let faults = Faults::default();
        let (link, served) = serve_faulty_in_process(node.as_ref().clone(), faults.clone());
        (link, faults, served)
    };
    let ((primary, faults, _a), (replica, spare, _b)) = (with_column().await, with_column().await);
    let links = [primary, NodeLink::local(node(1000, None).await)];
    let service = || {
        cold_over(&links, false)
            .with_link(REPLICA, replica.clone())
            .with_replicas(vec![Some(REPLICA.into()), None])
    };
    for (partial, column) in [(true, "only"), (false, "only"), (true, "onyl")] {
        for (name, search) in one_naming(column) {
            let case = format!("{name}, {column}, partial {partial}");
            let search = search.under(partial, LONG, LONG);
            let whole = search.ask(&service()).await;
            assert_eq!(whole.is_ok(), column == "only", "{case}");
            for before in [None, Some(0)] {
                let failing = faults.clone();
                let down = async move { failing.take_down(tonic::Code::Unavailable) };
                match before {
                    None => down.await,
                    Some(passed) => faults.change_after_any(passed, down),
                }
                let found = search.ask(&service()).await;
                faults.heal();
                match (&whole, found) {
                    (Ok(whole), found) => assert_eq!(found.expect(&case).rows, whole.rows),
                    (Err(_), found) => {
                        let refused = found.expect_err(&case);
                        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{case}");
                    }
                }
            }
            // With no copy left, no search with this column has an answer.
            faults.take_down(tonic::Code::Unavailable);
            spare.take_down(tonic::Code::Unavailable);
            let refused = search.ask(&service()).await.expect_err(&case);
            faults.heal();
            spare.heal();
            let refusals = [tonic::Code::InvalidArgument, tonic::Code::Unavailable];
            assert!(refusals.contains(&refused.code()), "{case}: {refused}");
        }
    }
}

/// A search of each kind that filters by `column` or by one that every shard has.
fn one_naming(column: &str) -> Vec<(String, Search)> {
    let filter = format!("{column} >= 0 || size >= 0");
    let mut found = searches();
    found.retain_mut(|(_, search)| match search {
        Search::Text(request) => {
            request.filter = filter.clone();
            true
        }
        Search::Hybrid(request) => {
            request.filter = filter.clone();
            true
        }
        Search::Query(_) => false,
    });
    let mut query = queries().remove(0).1;
    query.projections = vec![NamedProjection {
        name: "value".into(),
        expression: column.into(),
    }];
    found.push(("query".into(), Search::Query(Box::new(query))));
    found
}
