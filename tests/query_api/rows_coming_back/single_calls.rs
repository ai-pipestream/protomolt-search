//! What a shard and the relays over it say beside the calls whose answer a
//! request never takes alone: another call of the same request says it too.

use pipestream_search::cel::{compile_filter, compile_value};
use pipestream_search::pb::{
    boolean_plan_leaf, boolean_plan_node, search_shard_request, search_shard_response,
    stream_search_request, stream_search_response, AggregateShardRequest, Bm25FieldLeg,
    Bm25PhraseQueryRequest, BooleanPlanFilter, BooleanPlanGroup, BooleanPlanLeaf, BooleanPlanNode,
    BooleanShardRequest, CompiledAggregation, CompiledPercentile, ExpandParentsRequest,
    ExpandTermPrefixRequest, FilterBitmapRequest, HealthRequest, LexicalBitmapRequest,
    LineageField, QuantileCountsRequest, QuantileTarget, ResolveParentsRequest, SearchShardRequest,
    StartShardSearch, StartStreamSearch, StreamSearchRequest, VectorBitmapRequest,
};
use pipestream_search::phrases::GlossaryEntry;
use tokio_stream::StreamExt;
use tonic::transport::Channel;

use super::*;

type Client = NodeServiceClient<Channel>;
type Notes = Vec<(&'static str, Option<RowsComingBack>)>;

/// A glossary with the word that half of the rows hold.
pub(super) fn glossary() -> Arc<PhraseIndex> {
    let zebra = GlossaryEntry {
        id: "zebra".into(),
        term: "zebra".into(),
    };
    Arc::new(PhraseIndex::new(vec![zebra], "phrases".into(), None, false, false).unwrap())
}

/// Send `$request` by `$call`, and take the note beside the answer.
macro_rules! told {
    ($client:expr, $call:ident, $request:expr) => {{
        let answer = $client.$call($request).await;
        let answer = answer.unwrap_or_else(|error| panic!("{}: {error}", stringify!($call)));
        (stringify!($call), note(&answer))
    }};
}

/// The sets a membership is put together from.
async fn told_beside_sets(client: &mut Client) -> Notes {
    let filter = FilterBitmapRequest {
        filter: compile_filter("year >= 1").unwrap(),
        ..Default::default()
    };
    let terms = LexicalBitmapRequest {
        terms: vec!["zebra".into()],
        ..Default::default()
    };
    let vectors = VectorBitmapRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        ..Default::default()
    };
    let plan = BooleanPlanFilter {
        filter: compile_filter("year >= 1").unwrap(),
        ..Default::default()
    };
    let boolean = BooleanShardRequest {
        root: Some(BooleanPlanGroup {
            must: vec![BooleanPlanNode {
                node: Some(boolean_plan_node::Node::Leaf(0)),
            }],
            ..Default::default()
        }),
        leaves: vec![BooleanPlanLeaf {
            leaf: Some(boolean_plan_leaf::Leaf::Filter(plan)),
        }],
        depth: 5,
        ..Default::default()
    };
    let parents = ExpandParentsRequest {
        parent_ids: vec![(SHARD_DOCS / 2) as u64],
        max_rows_per_parent: 10,
        ..Default::default()
    };
    let own_parents = ResolveParentsRequest {
        doc_ids: vec![SHARD_DOCS as u64],
        fields: vec![LineageField::ParentId as i32],
        ..Default::default()
    };
    vec![
        told!(client, resolve_filter_bitmap, filter),
        told!(client, resolve_lexical_bitmap, terms),
        told!(client, resolve_vector_bitmap, vectors),
        told!(client, evaluate_boolean, boolean),
        told!(client, expand_parents, parents),
        told!(client, resolve_parents, own_parents),
    ]
}

/// Counts over the rows, and over the words in them.
async fn told_beside_counts(client: &mut Client) -> Notes {
    let year = || Some(compile_value("year").unwrap());
    let count = AggregateShardRequest {
        aggregations: vec![CompiledAggregation {
            expr: year(),
            op: AggregateOp::Count as i32,
            name: "rows".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let counted = client.aggregate_shard(count).await.unwrap();
    let beside_the_count = note(&counted);
    // The second round of a percentile reads the version the first one read.
    let counted = counted.into_inner();
    let below = QuantileCountsRequest {
        exprs: vec![CompiledPercentile {
            expr: year(),
            name: "year".into(),
        }],
        targets: vec![QuantileTarget {
            expr_index: 0,
            threshold_bits: 9.0_f64.to_bits(),
        }],
        expected_stats_epoch: counted.stats_epoch,
        expected_stats_incarnation: counted.stats_incarnation,
        ..Default::default()
    };
    let words = ExpandTermPrefixRequest {
        field: "body".into(),
        prefix: "ze".into(),
        cap: 10,
        ..Default::default()
    };
    vec![
        ("aggregate_shard", beside_the_count),
        told!(client, quantile_counts, below),
        told!(client, expand_term_prefix, words),
        told!(client, health, HealthRequest {}),
    ]
}

/// Beside the hits of a phrase.
async fn told_beside_a_phrase(client: &mut Client) -> Notes {
    let phrases = glossary();
    let query = Bm25QueryRequest {
        k: 5,
        global_doc_count: N_DOCS as u64,
        fields: vec![Bm25FieldLeg {
            field: "phrases".into(),
            terms: vec!["zebra".into()],
            global_total_doc_length: N_DOCS as u64,
            global_doc_frequencies: vec![1],
            weight: 1.0,
            k1: 1.2,
            b: 0.75,
            analysis_fingerprint: phrases.fingerprint(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let phrase = Bm25PhraseQueryRequest {
        query: Some(query),
        phrase_leg: 0,
        phrase_term_weights: vec![1.0],
    };
    vec![told!(client, bm25_phrase_query, phrase)]
}

/// What a scan says: its note, which comes before its first row, and the
/// issues in its last message.
type Scanned = (&'static str, Option<RowsComingBack>, Vec<QueryIssue>);

/// A relay opens a scan before its children answer, so there the last
/// message says it.
async fn told_by_scans(client: &mut Client, qvec: &[f32]) -> [Scanned; 2] {
    let scan = StartShardSearch {
        k: 5,
        vector: qvec.to_vec(),
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        allow_partial_results: true,
        ..Default::default()
    };
    let scan = SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(scan)),
    };
    let stream = StartStreamSearch {
        vector: qvec.to_vec(),
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        allow_partial_results: true,
        ..Default::default()
    };
    let stream = StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(stream)),
    };
    let scan = client.search_shard(tokio_stream::iter([scan])).await;
    let scan = scan.unwrap();
    let beside = note(&scan);
    let messages: Vec<_> = scan.into_inner().collect().await;
    let done = messages.into_iter().find_map(|message| {
        let search_shard_response::Payload::Done(done) = message.unwrap().payload? else {
            return None;
        };
        Some(done.issues)
    });
    let scan = ("search_shard", beside, done.unwrap());

    let stream = client.stream_search(tokio_stream::iter([stream])).await;
    let stream = stream.unwrap();
    let beside = note(&stream);
    let messages: Vec<_> = stream.into_inner().collect().await;
    let done = messages.into_iter().find_map(|message| {
        let stream_search_response::Payload::Summary(done) = message.unwrap().payload? else {
            return None;
        };
        Some(done.issues)
    });
    [scan, ("stream_search", beside, done.unwrap())]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_call_that_selects_or_counts_rows_says_so_for_itself() {
    let fleet = Restarted::start_with("coming_back_calls", Some(glossary())).await;
    let shard = fleet.addrs[1].clone();
    let (near, _, _near) = start_relay(vec![shard.clone()]).await;
    let (far, _, _far) = start_relay(vec![near.clone()]).await;
    let away = Some(RowsComingBack {
        rows: KEPT,
        shards: 1,
    });
    for expected in [away, None] {
        for (addr, is_relay) in [(&shard, false), (&near, true), (&far, true)] {
            let mut client = Client::connect(addr.clone()).await.unwrap();
            let mut told = told_beside_sets(&mut client).await;
            told.extend(told_beside_counts(&mut client).await);
            told.extend(told_beside_a_phrase(&mut client).await);
            for (call, note) in told {
                assert_eq!(note, expected, "{call} of {addr}");
            }
            for (call, note, issues) in told_by_scans(&mut client, &fleet.qvec).await {
                if !is_relay {
                    assert_eq!(note, expected, "{call} of {addr}");
                    continue;
                }
                let reasons: Vec<_> = issues.iter().map(|issue| issue.reason).collect();
                let away = QueryIssueReason::RowsComingBack as i32;
                let away = expected.map(|_| away);
                assert_eq!(reasons, Vec::from_iter(away), "{call} of {addr}");
                let counted = issues.iter().all(|issue| issue.detail.contains("2 rows"));
                assert!(counted, "{call} of {addr}: {issues:?}");
            }
        }
        fleet.bring_back().await;
    }
}
