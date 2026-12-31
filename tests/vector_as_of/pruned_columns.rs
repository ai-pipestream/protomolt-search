//! A column that only a shard the filter rules out has is a column all the same:
//! no shard that is asked knows it, and it is not misspelled.

use super::hybrid::{cold_over, hybrid};
use super::hybrid_shards::{placed_over, relayed};
use super::queries::{answer, of, vectors};
use super::query_ruled_out::shapes;
use super::ruled_out_down::{below_a_relay_of, beside_a_relay_of, relay_over};
use super::*;
use pipestream_search::coordinator::FanoutLimits;

/// Shard 0 holds the red rows and has the column `only`; shard 1 holds the blue ones.
/// Their rows follow on each other, as a relay wants them to.
async fn links() -> Vec<NodeLink> {
    let rows = ROWS as u64;
    let red = node_with(0, None, &["size", "only"]).await;
    delete(&red, (0..rows).filter(|row| row % 2 == 1).collect()).await;
    let blue = node(rows, None).await;
    let even = (0..rows).filter(|row| row % 2 == 0);
    delete(&blue, even.map(|row| rows + row).collect()).await;
    vec![NodeLink::local(red), NodeLink::local(blue)]
}

/// Asks blue rows only, and names `column`.
fn blue_or(column: &str) -> String {
    format!("color == 'blue' && ({column} > 5 || size > 5)")
}

fn stage(column: &str) -> ScoreStage {
    ScoreStage {
        op: ScoreOp::AddLinear as i32,
        column: column.into(),
        weight: 1.0,
        ..Default::default()
    }
}

/// Change `node` and every one below it.
fn each(query: &mut SelectionQuery, change: &dyn Fn(&mut selection_query::Node)) {
    let node = query.node.as_mut().expect("a node");
    change(node);
    let below: Vec<_> = match node {
        selection_query::Node::Composite(all) => all.clauses.iter_mut().collect(),
        selection_query::Node::Boolean(root) => {
            let clauses = root.must.iter_mut().chain(&mut root.should);
            clauses.chain(&mut root.must_not).collect()
        }
        _ => Vec::new(),
    };
    below.into_iter().for_each(|clause| each(clause, change));
}

fn filters_by(query: &mut QueryRequest, column: &str) {
    each(query.selection.as_mut().unwrap(), &|node| {
        if let selection_query::Node::Filter(filter) = node {
            filter.predicate = Some(filter_query::Predicate::Cel(blue_or(column)));
        }
    });
}

fn scores_by(query: &mut QueryRequest, column: &str) {
    each(query.selection.as_mut().unwrap(), &|node| {
        let selection_query::Node::Search(search) = node else {
            return;
        };
        if let Some(search_query::Query::Lexical(text)) = &mut search.query {
            text.score_stages = vec![stage(column)];
        }
    });
}

fn projects(query: &mut QueryRequest, column: &str) {
    query.projections = vec![NamedProjection {
        name: column.into(),
        expression: column.into(),
    }];
}

fn sums(query: &mut QueryRequest, column: &str) {
    query.aggregate = Some(AggregateRequest {
        aggregations: vec![Aggregation {
            name: "sum".into(),
            expression: column.into(),
            op: AggregateOp::Sum as i32,
            ..Default::default()
        }],
        ..Default::default()
    });
}

fn takes_the_middle(query: &mut QueryRequest, column: &str) {
    query.aggregate = Some(AggregateRequest {
        percentiles: vec![PercentileSpec {
            name: "middle".into(),
            expression: column.into(),
            percentiles: vec![0.5],
        }],
        ..Default::default()
    });
}

fn sorts_by(query: &mut QueryRequest, column: &str) {
    query.sort = vec![QuerySort {
        column: column.into(),
        ..Default::default()
    }];
    query.selection_k = 0;
}

type Use = fn(&mut QueryRequest, &str);

const USES: [(&str, Use); 6] = [
    ("filter", filters_by),
    ("score", scores_by),
    ("value", projects),
    ("sum", sums),
    ("percentile", takes_the_middle),
    ("sort", sorts_by),
];

/// What a client reads of an answer, without how it was found.
fn read(answer: QueryResponse) -> impl PartialEq + std::fmt::Debug {
    let status = (answer.status, answer.issues);
    (answer.hits, answer.groups, answer.aggregate, status)
}

/// Every use of a column in every shape of a query, against the same without a
/// placement, which asks both shards.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_may_name_a_column_of_a_ruled_out_shard() {
    let links = links().await;
    let (everywhere, placed) = (cold_over(&links, true), placed_over(&links));
    let mut served = std::collections::BTreeMap::new();
    for (shape, query) in shapes() {
        for (name, uses) in USES {
            let case = format!("{name}, {shape}");
            let of = |column| {
                let mut query = query.clone();
                uses(&mut query, column);
                query
            };
            let Ok(whole) = answer(&everywhere, &of("only")).await else {
                // The shape does not take this use of a column.
                answer(&placed, &of("only")).await.expect_err(&case);
                continue;
            };
            let found = answer(&placed, &of("only")).await.expect(&case);
            assert_eq!(read(found), read(whole), "{case}");
            if of("onyl") != of("only") {
                let refused = answer(&placed, &of("onyl")).await.expect_err(&case);
                assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{case}");
                *served.entry(name).or_insert(0) += 1;
            }
        }
    }
    assert_eq!(served.len(), USES.len(), "{served:?}");
}

type Found = (String, Result<Vec<(u64, u32)>, Status>);

/// The vector, text and hybrid searches of `column`, by what they are.
async fn searches(service: &CoordinatorServiceImpl, column: &str) -> Vec<Found> {
    let mut found = hybrids(service, column).await;
    found.extend(texts(service, column).await);
    found.extend(scans(service, column).await);
    found
}

async fn hybrids(service: &CoordinatorServiceImpl, column: &str) -> Vec<Found> {
    let mut found = Vec::new();
    for fusion in [
        FusionMode::GlobalRank,
        FusionMode::ScoreBlend,
        FusionMode::TwoLevel,
        FusionMode::Decomposed,
        FusionMode::Cascade,
    ] {
        let search = HybridSearchRequest {
            filter: blue_or(column),
            ..hybrid(fusion)
        };
        let answer = service.hybrid_search(Request::new(search)).await;
        let rows = answer.map(|answer| {
            let answer = answer.into_inner();
            let fused = answer.hits.iter();
            let fused = fused.map(|hit| (hit.doc_id, hit.fused_score.to_bits()));
            let ranked = answer.cascade_hits.iter();
            let ranked = ranked.map(|hit| (hit.doc_id, hit.bm25_score.to_bits()));
            fused.chain(ranked).collect()
        });
        found.push((format!("{fusion:?}"), rows));
    }
    found
}

async fn texts(service: &CoordinatorServiceImpl, column: &str) -> Vec<Found> {
    let words = Bm25SearchRequest {
        text: "row 5".into(),
        k: K,
        analysis: Some(body_spec()),
        filter: blue_or("size"),
        ..Default::default()
    };
    let filtered = Bm25SearchRequest {
        filter: blue_or(column),
        ..words.clone()
    };
    let begins = Bm25SearchRequest {
        prefixes: vec![TermPrefix {
            prefix: "ro".into(),
            max_expansions: 0,
        }],
        ..filtered.clone()
    };
    let scored = Bm25SearchRequest {
        score_stages: vec![stage(column)],
        ..words
    };
    let mut found = Vec::new();
    for (name, search) in [("words", filtered), ("begins", begins), ("scored", scored)] {
        let answer = service.bm25_search(Request::new(search)).await;
        let rows = answer.map(|answer| {
            let answer = answer.into_inner();
            let hits = answer.hits.iter();
            hits.map(|hit| (hit.doc_id, hit.score.to_bits())).collect()
        });
        found.push((name.into(), rows));
    }
    found
}

async fn scans(service: &CoordinatorServiceImpl, column: &str) -> Vec<Found> {
    let mut query = of(filtered(vectors()));
    query.selection_k = 0;
    filters_by(&mut query, column);
    let rows = answer(service, &query).await.map(|answer| {
        let hits = answer.hits.iter();
        hits.map(|hit| (hit.doc_id, hit.score.to_bits())).collect()
    });
    let mut found = vec![("query".into(), rows)];
    for streamed in [true, false] {
        let search = SearchRequest {
            vector: target(),
            k: K,
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            filter: blue_or(column),
            ..Default::default()
        };
        let service = service.clone().with_stream_search(streamed);
        let answer = service.search(Request::new(search)).await;
        let rows = answer.map(|answer| {
            let answer = answer.into_inner();
            let hits = answer.hits.iter();
            hits.map(|hit| (hit.vector_id, hit.score.to_bits()))
                .collect()
        });
        found.push((format!("vectors, streamed {streamed}"), rows));
    }
    found
}

/// The other searches, straight at the shards, above relays, and below one relay that
/// knows the placement, or below two.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_may_name_a_column_of_a_ruled_out_shard() {
    let links = links().await;
    let above = [relayed(&links[0]).await, relayed(&links[1]).await];
    let limit = std::time::Duration::from_secs(5);
    let beside = NodeLink::local(node(2000, None).await);
    let below_two = |service| async {
        let upper = relayed(&relay_over(service, limit).await).await;
        cold_over(&[upper, beside.clone()], true)
    };
    let mut not_served = Vec::new();
    for (route, placed, everywhere) in [
        ("direct", placed_over(&links), cold_over(&links, true)),
        ("above", placed_over(&above), cold_over(&above, true)),
        (
            "below",
            below_a_relay_of(placed_over(&links), limit).await,
            below_a_relay_of(cold_over(&links, true), limit).await,
        ),
        (
            "below two",
            below_two(placed_over(&links)).await,
            below_two(cold_over(&links, true)).await,
        ),
    ] {
        let whole = searches(&everywhere, "only").await;
        let found = searches(&placed, "only").await;
        let misspelled = searches(&placed, "onyl").await;
        for (((name, whole), (_, found)), (_, misspelled)) in
            whole.into_iter().zip(found).zip(misspelled)
        {
            let case = format!("{name}, {route}");
            let refused = misspelled.expect_err(&case);
            // A relay does not serve every fusion.
            let Ok(whole) = whole else {
                found.expect_err(&case);
                not_served.push(case);
                continue;
            };
            assert_eq!(found.expect(&case), whole, "{case}");
            assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{case}");
        }
    }
    let by_a_relay = ["above", "below", "below two"].map(|route| format!("TwoLevel, {route}"));
    assert_eq!(not_served, by_a_relay);
}

/// The relay's own shards don't know the column, but one beside the relay does. The
/// child that the filter rules out is away, and nothing needs it: whatever is found
/// without it by a column that every shard has is found by this one too.
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_needs_no_skipped_child_for_a_column_that_another_shard_has() {
    let faults = Faults::default();
    let red = node(0, None).await.as_ref().clone();
    let (red, _served) = serve_faulty_in_process(red, faults.clone());
    let blue = NodeLink::local(node(ROWS as u64, None).await);
    let beside = NodeLink::local(node_with(2000, None, &["size", "only"]).await);
    let wait = std::time::Duration::from_millis(100);
    let service = beside_a_relay_of(placed_over(&[red, blue]), wait, beside).await;
    // The modes that need the child wait for it that long, and are lost.
    let service = service.with_limits(FanoutLimits {
        shard_timeout: 10 * wait,
        ..Default::default()
    });
    let rows = |found: Vec<Found>| -> Vec<_> {
        let found = found.into_iter();
        found.map(|(name, rows)| (name, rows.ok())).collect()
    };
    let scanned = || {
        let scans = [
            "ShardLegs",
            "SearchShard",
            "StreamSearch",
            "ResolveFilterBitmap",
        ];
        scans.map(|rpc| faults.calls(rpc)).iter().sum::<usize>()
    };
    let known = rows(hybrids(&service, "size").await);
    let once = scanned();
    let whole = rows(hybrids(&service, "only").await);
    assert_eq!(
        scanned(),
        2 * once,
        "the well child is asked no more either"
    );
    for frozen in [false, true] {
        match frozen {
            true => faults.freeze(),
            false => faults.take_down(tonic::Code::Unavailable),
        }
        let without = rows(hybrids(&service, "size").await);
        let found = rows(hybrids(&service, "only").await);
        faults.heal();
        let mut spared = Vec::new();
        for (at, (name, found)) in found.into_iter().enumerate() {
            if known[at].1.is_some() && without[at] == known[at] {
                assert_eq!(found, whole[at].1, "{name}, frozen {frozen}");
                spared.push(name);
            }
        }
        assert_eq!(
            spared,
            ["GlobalRank", "ScoreBlend", "Cascade"],
            "frozen {frozen}"
        );
    }
}
