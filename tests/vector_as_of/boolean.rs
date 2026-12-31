//! `Query` with AND, OR and NOT, and with the beginnings of words, while a
//! shard is written to, and what one shard answers to both as of a version.

use super::hybrid::cold;
use super::hybrid_shards::one;
use super::queries::{answer, boost, check, facets, lexical, of, red, search, vectors, words};
use super::*;
use pipestream_search::cel;

fn matching(boolean: BooleanQuery) -> QueryRequest {
    let node = Some(selection_query::Node::Boolean(boolean));
    QueryRequest {
        selection_k: 0,
        ..of(SelectionQuery { node })
    }
}

/// `text` and every word that begins with 7.
fn sevens(text: &str) -> LexicalQuery {
    LexicalQuery {
        prefixes: vec![TermPrefix {
            prefix: "7".into(),
            max_expansions: 50,
        }],
        ..lexical(text)
    }
}

fn beginning(text: &str) -> SelectionQuery {
    search(search_query::Query::Lexical(sevens(text)))
}

pub(super) fn of_clauses() -> Vec<(&'static str, QueryRequest)> {
    let every = BooleanQuery {
        must: vec![red()],
        should: vec![words("row 5"), vectors()],
        aggregate: facets(),
        ..Default::default()
    };
    let without = BooleanQuery {
        must: vec![words("row 5")],
        must_not: vec![red()],
        ..Default::default()
    };
    let both = BooleanQuery {
        should: vec![words("row"), vectors()],
        minimum_should_match: 2,
        ..Default::default()
    };
    let boosted = QueryRequest {
        selection_k: 20,
        boosts: boost(words("7"), true),
        ..matching(both)
    };
    let only_filters = BooleanQuery {
        must_not: vec![red()],
        ..Default::default()
    };
    let nested = BooleanQuery {
        must: vec![matching(only_filters).selection.unwrap(), beginning("row")],
        ..Default::default()
    };
    vec![
        ("a filter and either, facets", matching(every)),
        ("text without a filter", matching(without)),
        ("both, boosted", boosted),
        ("nested, a beginning", matching(nested)),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_or_change_a_boolean_query() {
    check(of_clauses()).await;
}

pub(super) fn of_beginnings() -> Vec<(&'static str, QueryRequest)> {
    vec![
        ("a beginning", {
            QueryRequest {
                selection_k: 0,
                ..of(beginning("row 5"))
            }
        }),
        ("a beginning, boosted by one", {
            QueryRequest {
                k: 12,
                selection_k: 40,
                boosts: boost(beginning("6"), false),
                ..of(beginning("row"))
            }
        }),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_or_change_a_query_for_the_beginning_of_a_word() {
    check(of_beginnings()).await;
}

type Matches = (Vec<BooleanCandidate>, u64, Vec<u64>);

/// A tree over every kind of leaf.
fn tree(named: &TermStatsResponse, visibility: Option<DocumentVisibility>) -> BooleanShardRequest {
    use boolean_plan_leaf::Leaf;
    let lexical = Leaf::Lexical(BooleanPlanLexical {
        analysis_fingerprint: pipestream_search::analyzer::analysis_fingerprint(Some(&body_spec())),
        terms: vec!["row".into(), "5".into(), "0".into()],
        global_doc_count: 1000,
        global_total_doc_length: 2000,
        global_doc_frequencies: vec![1000, 7, 9],
        ..Default::default()
    });
    let dense = Leaf::Dense(BooleanPlanDense {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: target(),
        exact_fp32: false,
    });
    let small = Leaf::Filter(BooleanPlanFilter {
        filter: cel::compile_filter("size < 40").unwrap(),
        geo_filters: Vec::new(),
    });
    let leaf = |leaf| BooleanPlanNode {
        node: Some(boolean_plan_node::Node::Leaf(leaf)),
    };
    BooleanShardRequest {
        root: Some(BooleanPlanGroup {
            should: vec![leaf(0), leaf(1), leaf(2)],
            minimum_should_match: 1,
            ..Default::default()
        }),
        leaves: [lexical, dense, small]
            .map(|leaf| BooleanPlanLeaf { leaf: Some(leaf) })
            .to_vec(),
        depth: 200,
        visibility,
        expected_stats_epoch: named.stats_epoch,
        expected_stats_incarnation: named.stats_incarnation.clone(),
        as_of: named.rows.clone(),
        ..Default::default()
    }
}

/// The rows of a tree over every kind of leaf, and what it counts of them.
async fn matches(
    node: &Arc<NodeServiceImpl>,
    named: &TermStatsResponse,
    visibility: Option<DocumentVisibility>,
) -> Result<Matches, Status> {
    let percentiles = vec![CompiledPercentile {
        expr: Some(cel::compile_value("size").unwrap()),
        name: "p".into(),
    }];
    let plan = tree(named, visibility.clone());
    let folding = BooleanShardRequest {
        aggregate: Some(BooleanShardAggregate {
            percentiles: percentiles.clone(),
            ..Default::default()
        }),
        ..plan.clone()
    };
    let mut link = NodeLink::local(node.clone());
    let answer = link.evaluate_boolean(folding).await?.into_inner();
    let folded = answer.aggregate.unwrap();
    let receipt = answer.read_receipt.unwrap();
    for epoch in [answer.stats_epoch, receipt.stats_epoch, folded.stats_epoch] {
        assert_eq!(epoch, named.stats_epoch);
    }
    let round = QuantileCountsRequest {
        exprs: percentiles,
        targets: vec![QuantileTarget {
            expr_index: 0,
            threshold_bits: folded.percentile_partials[0].max_bits,
        }],
        boolean: Some(plan),
        visibility,
        expected_stats_epoch: named.stats_epoch,
        expected_stats_incarnation: named.stats_incarnation.clone(),
        as_of: named.rows.clone(),
        ..Default::default()
    };
    let counts = link.quantile_counts(round.clone()).await?.into_inner();
    assert_eq!(counts.counts, [folded.percentile_partials[0].present]);
    let apart = QuantileCountsRequest {
        as_of: None,
        ..round
    };
    let refused = link.quantile_counts(apart).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
    Ok((answer.candidates, answer.matched, counts.counts))
}

/// The words that begin with 7, and how many there are when two are too many.
async fn beginnings(
    node: &Arc<NodeServiceImpl>,
    named: &TermStatsResponse,
    visibility: Option<DocumentVisibility>,
) -> Result<(Vec<String>, u64), Status> {
    let ask = |cap| ExpandTermPrefixRequest {
        field: "body".into(),
        prefix: "7".into(),
        cap,
        visibility: visibility.clone(),
        as_of: named.rows.clone(),
    };
    let mut link = NodeLink::local(node.clone());
    let all = link.expand_term_prefix(ask(100)).await?.into_inner();
    let over = link.expand_term_prefix(ask(2)).await?.into_inner();
    assert_eq!(all.count, all.terms.len() as u64);
    assert!(over.terms.is_empty() || all.count <= 2);
    Ok((all.terms, over.count))
}

type Reads = Vec<(Matches, (Vec<String>, u64))>;

async fn reads(node: &Arc<NodeServiceImpl>, named: &TermStatsResponse) -> Result<Reads, Status> {
    let small = DocumentVisibility {
        filter: cel::compile_filter("size < 30").unwrap(),
    };
    let mut out = Vec::new();
    for view in [None, Some(small)] {
        let matches = matches(node, named, view.clone()).await?;
        out.push((matches, beginnings(node, named, view).await?));
    }
    Ok(out)
}

async fn document(node: &Arc<NodeServiceImpl>, text: &str) {
    let mut link = NodeLink::local(node.clone());
    let row = AddDocumentsRequest {
        open_from: link.health_now().await.waits_for_vector,
        text: text.into(),
        analysis: Some(body_spec()),
        integers: vec![IntegerValue {
            field: "size".into(),
            value: 1,
        }],
        ..Default::default()
    };
    link.add_documents(tokio_stream::iter([row])).await.unwrap();
}

async fn vector(node: &Arc<NodeServiceImpl>) {
    let vectors = AddVectorsRequest::vectors_only(target(), DIM as u32, TEST_MODEL);
    let link = NodeLink::local(node.clone());
    pipestream_search::harness::add_vectors(&link, tokio_stream::iter([vectors]))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_answers_a_boolean_tree_and_a_beginning_as_of_a_version() {
    let dir = dir::tempdir("boolean-as-of");
    let node = node(0, Some(dir.as_ref())).await;
    delete(&node, vec![3, 7]).await;
    let first = version(&node).await;
    let before = reads(&node, &first).await.unwrap();
    let (every, some) = (&before[0], &before[1]);
    assert_eq!(every.0 .1, ROWS as u64 - 2);
    assert_eq!(
        every.1 .1, 11,
        "7, which only a deleted row has, and 70 to 79"
    );
    assert!(some.0 .1 < 60 && some.1 .1 < 10, "{:?}", some.1);

    document(&node, "row 5 7late").await;
    document(&node, "row 5 7later 70").await;
    vector(&node).await;
    vector(&node).await;
    assert_eq!(reads(&node, &first).await.unwrap(), before, "added");
    delete(&node, vec![5, 70, 72, ROWS as u64]).await;
    assert_eq!(reads(&node, &first).await.unwrap(), before, "gone");
    let second = version(&node).await;
    let now = reads(&node, &second).await.unwrap();
    assert_eq!(now[0].0 .1, ROWS as u64 - 4);
    let added = |words: &[String]| ["7late", "7later"].map(|word| words.contains(&word.into()));
    // Only the restricted view leaves out the words of deleted rows.
    assert_eq!(added(&now[0].1 .0), [true, true]);
    assert_eq!(added(&now[1].1 .0), [false, true]);

    let mut link = NodeLink::local(node.clone());
    link.flush(FlushRequest {}).await.unwrap();
    document(&node, "row 5 7last").await;
    vector(&node).await;
    assert_eq!(reads(&node, &first).await.unwrap(), before, "sealed");
    assert_eq!(reads(&node, &second).await.unwrap(), now);

    let compacted = node.clone();
    tokio::task::spawn_blocking(move || compacted.compact_shard(&CompactShardRequest::default()))
        .await
        .unwrap()
        .unwrap();
    let refused = reads(&node, &first).await.unwrap_err();
    assert!(is_stale_stats_epoch(&refused), "{refused}");
    let refused = beginnings(&node, &first, None).await.unwrap_err();
    assert!(is_stale_stats_epoch(&refused), "{refused}");
}

/// A vector row without a document is a member of a vector clause alone, and
/// the documents that come behind it are none of the version before them.
#[tokio::test(flavor = "multi_thread")]
async fn a_boolean_tree_reads_rows_that_have_a_vector_or_a_document_alone() {
    let node = node(0, None).await;
    vector(&node).await;
    let first = version(&node).await;
    let before = reads(&node, &first).await.unwrap();
    let alone = |reads: &Reads| {
        let rows = &reads[0].0 .0;
        let found = rows.iter().find(|row| row.doc_id == ROWS as u64);
        found.unwrap().matched.clone()
    };
    assert_eq!(before[0].0 .1, ROWS as u64 + 1);
    assert_eq!(alone(&before), [1]);
    document(&node, "row 5 7late").await;
    assert_eq!(reads(&node, &first).await.unwrap(), before);
    let now = reads(&node, &version(&node).await).await.unwrap();
    assert_eq!(now[0].0 .1, ROWS as u64 + 2);
    assert_eq!(alone(&now), [1]);
}

/// A document whose vector comes after a version is none of the rows of a vector
/// clause there, though the row itself is one of the version.
#[tokio::test(flavor = "multi_thread")]
async fn a_boolean_tree_reads_a_document_without_the_vector_it_got_later() {
    let fleet = fleet().await;
    let node = &fleet.nodes[0];
    document(node, "row 5 7late").await;
    let first = version(node).await;
    let before = reads(node, &first).await.unwrap();
    vector(node).await;
    assert_eq!(reads(node, &first).await.unwrap(), before);

    // The same by a whole query: the next document waits for its vector when
    // the version is read, and gets it before the shard is searched.
    for (what, query) in of_clauses() {
        document(node, "row 5 7late").await;
        let still = answer(&cold(&fleet, false), &query).await.unwrap();
        let late = node.clone();
        let write = async move { vector(&late).await };
        fleet.faults[0].change_after("EvaluateBoolean", 0, write);
        let read = answer(&cold(&fleet, false), &query).await.unwrap();
        assert!(fleet.faults[0].changed(), "{what}");
        assert_eq!(read.hits, still.hits, "{what}");
        assert_eq!(read.aggregate, still.aggregate, "{what}");
    }
}

/// A new word with the beginning asked for is none of the words searched, and
/// the answer names those it did search.
#[tokio::test(flavor = "multi_thread")]
async fn a_word_added_while_a_beginning_is_searched_stays_out() {
    let fleet = fleet().await;
    let query = QueryRequest {
        selection_k: 0,
        ..of(beginning("row 5"))
    };
    let coordinator = cold(&fleet, false);
    let before = answer(&coordinator, &query).await.unwrap();
    assert_eq!(before.prefix_expansions[0].terms.len(), 11);
    let node = fleet.nodes[0].clone();
    let write = async move { one(&node, "row 5 7new", target()).await };
    // The words come with the version, the first call, and the counts after.
    fleet.faults[0].change_after("TermStats", 1, write);
    let read = answer(&cold(&fleet, false), &query).await.unwrap();
    assert!(fleet.faults[0].changed());
    assert_eq!(read, before);
    let now = answer(&coordinator, &query).await.unwrap();
    assert_eq!(now.prefix_expansions[0].terms.len(), 12);
}
