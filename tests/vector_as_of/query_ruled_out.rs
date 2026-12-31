//! `Query`, in every shape, when a shard that its filter rules out goes away:
//! under remembered statistics it goes on as if nothing had happened, and one
//! that wants a row of the shard does not.

use super::hybrid_shards::{placed_over, relayed};
use super::queries::{answer, of, of_text, of_vectors_and_filters, red, vectors};
use super::ruled_out_down::{sorted_fleet, SHARD_TIMEOUT_MS, SOON};
use super::*;
use pipestream_search::coordinator::FanoutLimits;
use std::time::Duration;

/// The filter that rules shard 0 out, where only red rows are.
fn blue() -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Filter(FilterQuery {
            id: "blue".into(),
            predicate: Some(filter_query::Predicate::Cel("color == 'blue'".into())),
        })),
    }
}

/// `query` with [`blue`] as a condition of every row, in place of the red
/// ones it may ask for.
pub(super) fn of_blue(mut query: QueryRequest) -> QueryRequest {
    let whole = query.selection.take().unwrap();
    let and = |mut clauses: Vec<SelectionQuery>| {
        clauses.retain(|clause| *clause != red());
        clauses.push(blue());
        clauses
    };
    let node = match whole.node.clone().unwrap() {
        selection_query::Node::Filter(_) => blue().node.unwrap(),
        selection_query::Node::Boolean(mut root) => {
            root.must = and(root.must);
            selection_query::Node::Boolean(root)
        }
        node => {
            let clauses = match node {
                selection_query::Node::Composite(all)
                    if all.operator() == SelectionOperator::And =>
                {
                    all.clauses
                }
                _ => vec![whole],
            };
            selection_query::Node::Composite(CompositeSearchStrategy {
                operator: SelectionOperator::And as i32,
                clauses: and(clauses),
                scoring: None,
            })
        }
    };
    QueryRequest {
        selection: Some(SelectionQuery { node: Some(node) }),
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        allow_partial_results: Some(false),
        ..query
    }
}

/// Every shape but one: the words with a beginning are read from all shards.
pub(super) fn shapes() -> Vec<(&'static str, QueryRequest)> {
    let shapes = of_text().into_iter().chain(of_vectors_and_filters());
    let shapes = shapes
        .chain(queries())
        .chain(super::documents::of_groups())
        .chain(super::documents::of_whole_documents())
        .chain(super::boolean::of_clauses())
        .filter(|(name, _)| !name.contains("beginning"));
    shapes.map(|(name, query)| (name, of_blue(query))).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remembered_query_does_without_a_ruled_out_shard_that_is_down() {
    does_without(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remembered_query_does_without_a_ruled_out_relay_whose_shard_is_down() {
    does_without(true).await;
}

/// Ask every shape once, and again while the shard the filter rules out, or the
/// one under its relay, is gone or frozen.
async fn does_without(relay: bool) {
    let fleet = sorted_fleet().await;
    let mut links = fleet.links.clone();
    if relay {
        links[0] = relayed(&links[0]).await;
    }
    for (name, mut query) in shapes() {
        let limits = FanoutLimits {
            version_check_timeout: Duration::from_millis(50),
            ..Default::default()
        };
        // It remembers what this query told it, and no more.
        let service = placed_over(&links).with_limits(limits);
        let whole = answer(&service, &query).await.expect(name);
        assert_eq!(whole.status, QueryStatus::Success as i32, "{name}");
        assert!(!whole.hits.is_empty() || !whole.groups.is_empty(), "{name}");
        for (frozen, partial) in [(false, false), (false, true), (true, false), (true, true)] {
            match frozen {
                false => fleet.faults[0].take_down(tonic::Code::Unavailable),
                true => fleet.faults[0].freeze(),
            }
            query.allow_partial_results = Some(partial);
            let case = format!("{name}, relay {relay}, frozen {frozen}, partial {partial}");
            let found = tokio::time::timeout(SOON, answer(&service, &query)).await;
            assert_eq!(found.expect(&case).expect(&case), whole, "{case}");
        }
        fleet.faults[0].heal();
    }
}

/// A shard that says nothing at the pin is asked nothing more: each call would
/// wait for it anew.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_ruled_out_shard_is_waited_for_once() {
    waited_for_once(false).await;
}

/// Beside a relay, which names no rows, a query reads the versions again at its
/// end and checks the counts it remembers. Neither waits for the shard anew.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_ruled_out_shard_is_waited_for_once_beside_a_relay() {
    waited_for_once(true).await;
}

async fn waited_for_once(beside_a_relay: bool) {
    let fleet = sorted_fleet().await;
    let mut links = fleet.links.clone();
    if beside_a_relay {
        links[1] = relayed(&links[1]).await;
    }
    let later = || {
        let rpcs = [
            "AggregateShard",
            "QuantileCounts",
            "VectorRescore",
            "Bm25Rescore",
            "ResolveParents",
            "FetchValues",
        ];
        rpcs.map(|rpc| fleet.faults[0].calls(rpc))
    };
    let check = Duration::from_millis(500);
    let mut needed = 0;
    for (name, query) in shapes() {
        let limits = FanoutLimits {
            version_check_timeout: check,
            ..Default::default()
        };
        let service = placed_over(&links).with_limits(limits);
        let before = later();
        let whole = answer(&service, &query).await.expect(name);
        needed += usize::from(later() != before);
        fleet.faults[0].freeze();
        let (before, asked) = (later(), std::time::Instant::now());
        let found = answer(&service, &query).await.expect(name);
        assert_eq!(found, whole, "{name}");
        assert_eq!(later(), before, "{name}");
        assert!(asked.elapsed() < check * 2, "{name}: {:?}", asked.elapsed());
        fleet.faults[0].heal();
    }
    assert!(
        needed > 10,
        "{needed} shapes ask the shard once it is heard"
    );
}

/// What a ruled-out shard is still needed for, and a shard that is wanted.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_needs_the_shard_that_is_down_is_refused() {
    let fleet = sorted_fleet().await;
    let service = placed_over(&fleet.links);
    let needing = super::boolean::of_beginnings().into_iter();
    let needing: Vec<_> = needing
        .map(|(name, query)| (name, of_blue(query)))
        .collect();
    let unknown = QueryRequest {
        projections: vec![NamedProjection {
            name: "p".into(),
            expression: "nowhere".into(),
        }],
        selection_k: 0,
        ..of_blue(of(vectors()))
    };
    for (name, query) in shapes().iter().chain(&needing) {
        answer(&service, query).await.expect(name);
    }
    let misspelled = answer(&service, &unknown).await.unwrap_err();
    assert_eq!(misspelled.code(), tonic::Code::InvalidArgument);
    assert!(misspelled.message().contains("nowhere"), "{misspelled}");
    fleet.faults[0].take_down(tonic::Code::Unavailable);
    let refused = answer(&service, &needing[0].1).await.unwrap_err();
    let reason = "also from one that the filter rules out";
    assert!(refused.message().contains(reason), "{refused}");
    // The shard that is away may know the column.
    let unknown = [("an unknown column", unknown)];
    for (name, query) in needing.iter().chain(&unknown) {
        let refused = answer(&service, query).await.expect_err(name);
        assert_eq!(
            refused.code(),
            tonic::Code::Unavailable,
            "{name}: {refused}"
        );
    }
    fleet.faults[0].heal();
    fleet.faults[1].take_down(tonic::Code::Unavailable);
    for (name, query) in shapes() {
        let refused = answer(&service, &query).await.expect_err(name);
        assert_eq!(
            refused.code(),
            tonic::Code::Unavailable,
            "{name}: {refused}"
        );
    }
}

/// A shard whose rows the query wants and that goes away while it runs: no
/// answer without them passes for a whole one.
#[tokio::test(flavor = "multi_thread")]
async fn a_wanted_shard_that_goes_away_during_a_query_is_missed() {
    // A row meets a tree without its SHOULD, and never its MUST NOT.
    let clause = |should: Vec<SelectionQuery>, must_not: Vec<SelectionQuery>| {
        let node = selection_query::Node::Boolean(BooleanQuery {
            should,
            must_not,
            ..Default::default()
        });
        QueryRequest {
            selection_k: 0,
            shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
            allow_partial_results: Some(false),
            ..of(SelectionQuery { node: Some(node) })
        }
    };
    let trees = [
        (
            "blue is one way in",
            clause(vec![blue(), vectors()], vec![]),
        ),
        ("blue is out", clause(vec![vectors()], vec![blue()])),
    ];
    let of_shard_1 = shapes().into_iter().map(|(name, query)| (1, name, query));
    let of_shard_0 = trees.into_iter().map(|(name, query)| (0, name, query));
    let fleet = sorted_fleet().await;
    for (shard, name, query) in of_shard_1.chain(of_shard_0) {
        let service = placed_over(&fleet.links);
        let whole = answer(&service, &query).await.expect(name);
        let faults = &fleet.faults[shard];
        let mut refused = 0;
        for passed in 0.. {
            let case = format!("{name}, down before call {passed}");
            let gone = faults.clone();
            faults.change_after_any(passed, async move {
                gone.take_down(tonic::Code::Unavailable);
            });
            let found = answer(&service, &query).await;
            if !faults.changed() {
                // Nor may it go down in the next query.
                faults.change_after_any(1_000_000, async {});
                break;
            }
            faults.heal();
            match found {
                Ok(found) => assert_eq!(found, whole, "{case}"),
                Err(error) => {
                    assert_eq!(error.code(), tonic::Code::Unavailable, "{case}: {error}");
                    refused += 1;
                }
            }
        }
        assert!(refused > 1, "{name}: {refused} calls were missed");
    }
}

/// Longer than a version check waits.
const LATE: Duration = Duration::from_millis(400);

/// The ruled-out shard restarted, and tells its version late while it answers the rest in
/// time. The query needs no row of it, so it may not be refused for that.
#[tokio::test(flavor = "multi_thread")]
async fn a_ruled_out_shard_that_restarted_and_is_late_does_not_refuse_a_query() {
    let fleet = sorted_fleet().await;
    let service = placed_over(&fleet.links);
    let query = of_blue(QueryRequest {
        selection_k: 0,
        ..of(vectors())
    });
    answer(&service, &query).await.unwrap();
    let other = node(0, None).await;
    let odd = (0..ROWS as u64).filter(|row| row % 2 == 1);
    delete(&other, odd.collect()).await;
    fleet.faults[0].restart_as(other.as_ref().clone());
    fleet.faults[0].slow_start("TermStats", LATE);
    // A coordinator without a placement waits for the shard, as this one did before.
    let whole = answer(&super::hybrid::cold_over(&fleet.links, true), &query)
        .await
        .unwrap();
    let mut refused = Vec::new();
    for _ in 0..4 {
        match answer(&service, &query).await {
            Ok(found) => assert_eq!(found.hits, whole.hits),
            Err(error) => refused.push(error.message().to_string()),
        }
        tokio::time::sleep(LATE).await;
    }
    assert!(refused.len() < 2, "refused again and again: {refused:?}");
}

/// Only the ruled-out shard has a column that the query names, and it tells its
/// version late. It is asked for the column all the same: no other shard can say
/// that it is not misspelled.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_shard_is_asked_for_a_column_that_no_other_has() {
    let fleet = sorted_fleet().await;
    let other = node_with(0, None, &["size", "only"]).await;
    let odd = (0..ROWS as u64).filter(|row| row % 2 == 1);
    delete(&other, odd.collect()).await;
    fleet.faults[0].restart_as(other.as_ref().clone());
    let facets = AggregateRequest {
        aggregations: vec![Aggregation {
            name: "sum".into(),
            expression: "only".into(),
            op: AggregateOp::Sum as i32,
            ..Default::default()
        }],
        ..Default::default()
    };
    let value = NamedProjection {
        name: "only".into(),
        expression: "only".into(),
    };
    let of_only = |change: &dyn Fn(&mut QueryRequest)| {
        let mut query = of(vectors());
        query.selection_k = 0;
        change(&mut query);
        of_blue(query)
    };
    let queries = [
        (
            "a sum",
            of_only(&|query| query.aggregate = Some(facets.clone())),
        ),
        (
            "a value",
            of_only(&|query| query.projections = vec![value.clone()]),
        ),
    ];
    for (name, query) in queries {
        let service = placed_over(&fleet.links);
        let whole = answer(&service, &query).await.expect(name);
        fleet.faults[0].slow_start("TermStats", LATE);
        for _ in 0..3 {
            let mut found = answer(&service, &query).await.expect(name);
            // The shard is asked too, once no other knows the column.
            found.coverage = whole.coverage;
            assert_eq!(found, whole, "{name}");
        }
        fleet.faults[0].heal();
    }
}

/// A shard whose rows the query wants is waited for, never read as remembered.
#[tokio::test(flavor = "multi_thread")]
async fn a_wanted_shard_that_is_late_shows_what_was_written() {
    let fleet = sorted_fleet().await;
    let service = placed_over(&fleet.links);
    let query = of_blue(QueryRequest {
        selection_k: 0,
        ..of(vectors())
    });
    let before = answer(&service, &query).await.unwrap();
    delete(&fleet.nodes[1], vec![before.hits[0].doc_id]).await;
    fleet.faults[1].slow_start("TermStats", LATE);
    let after = answer(&service, &query).await.unwrap();
    assert_eq!(after.hits[0].doc_id, before.hits[1].doc_id);
}
