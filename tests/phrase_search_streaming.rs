//! `PhraseSearch` over the candidate stream: the answer is the unary route's
//! bit for bit, on a flat fleet and through a relay, and a malformed opening
//! message is refused.

use std::sync::Arc;

use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{start_empty_phrase_node, start_relay};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::bm25_query_stream_request::Payload as Down;
use pipestream_search::pb::bm25_query_stream_response::Payload as Up;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddDocumentsRequest, Bm25FieldLeg, Bm25PhraseQueryRequest, Bm25QueryRequest, Bm25QueryResponse,
    Bm25QueryStreamRequest, Bm25SearchRequest, Bm25SearchResponse, Bm25StreamCompletion,
    FieldTerms, FloorUpdate, FlushRequest, PhraseSearchOptions, PhraseSearchRequest,
    TermStatsRequest,
};
use pipestream_search::phrases::{GlossaryEntry, PhraseIndex};
use tonic::{Code, Request, Status};

const SHARDS: usize = 3;
const ROWS: usize = 400;
/// Each query, and whether it names a concept of the glossary.
const QUERIES: [(&str, bool); 4] = [
    ("New York City food", true),
    ("hot dog", true),
    ("best food in new york", true),
    ("city dog", false),
];

type Client = NodeServiceClient<tonic::transport::Channel>;
type Server = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

fn phrase_index() -> Arc<PhraseIndex> {
    let entry = |id: &str, term: &str| GlossaryEntry {
        id: id.into(),
        term: term.into(),
    };
    let entries = vec![
        entry("nyc", "New York City"),
        entry("new-york", "New York"),
        entry("hot-dog", "Hot Dog"),
        entry("city-food", "City Food"),
    ];
    Arc::new(PhraseIndex::new(entries, "phrases".into(), None, true, false).unwrap())
}

/// Row `row` of the corpus: words and concepts in shares that differ, with
/// many equal scores across shards.
fn text(row: usize) -> String {
    const PARTS: [&str; 7] = [
        "New York City",
        "New York",
        "Hot Dog",
        "city food",
        "york",
        "dog",
        "best",
    ];
    let mixed = (row as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40;
    let mut words = vec!["food"];
    for (at, part) in PARTS.iter().enumerate() {
        if mixed >> (2 * at) & 3 == 0 {
            words.push(part);
        }
    }
    words.join(" plain ")
}

async fn shard(at: usize) -> (String, Server) {
    let config = NodeConfig {
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        bm25_fields: vec!["body".into(), "phrases".into()],
        slot_offset: (at * ROWS) as u64,
        ..Default::default()
    };
    let (addr, server) = start_empty_phrase_node(config, phrase_index()).await;
    let mut client = Client::connect(addr.clone()).await.unwrap();
    let documents = (0..ROWS).map(move |row| AddDocumentsRequest {
        text: text(at * ROWS + row),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    client
        .add_documents(tokio_stream::iter(documents))
        .await
        .unwrap();
    // A sealed segment has the block bounds a scan can prune by; the last
    // shard keeps its rows in the buffer, which has none.
    if at + 1 < SHARDS {
        client.flush(FlushRequest {}).await.unwrap();
    }
    (addr, server)
}

fn coordinator(addrs: Vec<String>, stream: bool) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs)
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_phrase_index(Some(phrase_index()))
        .with_bm25_stream(stream)
}

async fn search(coordinator: &CoordinatorServiceImpl, text: &str, k: u32) -> Bm25SearchResponse {
    let request = PhraseSearchRequest {
        collection: String::new(),
        base: Some(Bm25SearchRequest {
            text: text.into(),
            k,
            analysis: Some(body_spec()),
            ..Default::default()
        }),
        options: Some(PhraseSearchOptions {
            weight_per_token: 0.75,
            max_weight: 2.0,
        }),
    };
    SearchService::phrase_search(coordinator, Request::new(request))
        .await
        .unwrap()
        .into_inner()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_phrase_search_answers_what_the_unary_one_does() {
    let mut addrs = Vec::new();
    for at in 0..SHARDS {
        addrs.push(shard(at).await.0);
    }
    let (left, _, _left) = start_relay(addrs[..2].to_vec()).await;
    let (right, _, _right) = start_relay(addrs[2..].to_vec()).await;
    let unary = coordinator(addrs.clone(), false);
    let streamed = [
        ("fleet", coordinator(addrs, true)),
        ("relay", coordinator(vec![left, right], true)),
    ];
    for (text, named) in QUERIES {
        for k in [1, 10, 150, (SHARDS * ROWS) as u32] {
            let want = search(&unary, text, k).await;
            assert!(!want.hits.is_empty(), "{text:?} k={k}: the query matched");
            let concept = want.hits[0].terms.iter().any(|t| t.field == "phrases");
            assert_eq!(concept, named, "{text:?} k={k}: whether a concept scored");
            for (name, coordinator) in &streamed {
                let got = search(coordinator, text, k).await;
                assert_eq!(got.hits, want.hits, "{name} {text:?} k={k}");
            }
        }
    }
}

/// A relay that has lost a shard stands beside one that has them all, or that lacks the
/// same shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phrase_search_uses_the_second_copy_of_a_relay() {
    let ((first, _first), (second, _second)) = (shard(0).await, shard(1).await);
    // Nothing listens there.
    let gone = "http://127.0.0.1:1".to_string();
    let (short, _, _short) = start_relay(vec![first.clone(), gone.clone()]).await;
    let (as_short, _, _as_short) = start_relay(vec![first.clone(), gone]).await;
    let (well, _, _well) = start_relay(vec![first.clone(), second.clone()]).await;
    for stream in [false, true] {
        for (copy, shards, below) in [
            (&well, (2, 0), vec![first.clone(), second.clone()]),
            (&as_short, (1, 1), vec![first.clone()]),
        ] {
            let over = coordinator(vec![short.clone()], stream)
                .with_replicas(vec![Some(copy.clone())])
                .with_allow_partial_results(true);
            let got = search(&over, "hot dog", 10).await;
            let coverage = got.coverage.unwrap();
            let told = (coverage.shards_complete, coverage.shards_missing);
            assert_eq!(told, shards, "stream {stream}: {:?}", got.issues);
            let want = search(&coordinator(below, stream), "hot dog", 10).await;
            assert_eq!(got.hits, want.hits, "stream {stream}, {shards:?}");
        }
    }
}

/// A phrase query for "New York City" as a coordinator would send it.
async fn phrase_query(client: &mut Client, weights: Vec<f32>) -> Bm25PhraseQueryRequest {
    let index = phrase_index();
    let terms = |field: &str, terms: Vec<String>| FieldTerms {
        field: field.into(),
        terms,
    };
    let concepts = index.query_terms("New York City");
    let concepts = concepts.into_iter().map(|(term, _)| term).collect();
    let fields = vec![
        terms("body", vec!["york".into()]),
        terms("phrases", concepts),
    ];
    let request = TermStatsRequest {
        fields: fields.clone(),
        ..Default::default()
    };
    let stats = client.term_stats(request).await.unwrap().into_inner();
    let legs = fields.into_iter().zip(&stats.field_stats).enumerate();
    let legs = legs.map(|(at, (field, stats))| Bm25FieldLeg {
        field: field.field,
        terms: field.terms,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.doc_frequencies.clone(),
        weight: 1.0,
        analysis_fingerprint: [
            pipestream_search::analyzer::analysis_fingerprint(Some(&body_spec())),
            index.fingerprint(),
        ][at],
        ..Default::default()
    });
    Bm25PhraseQueryRequest {
        query: Some(Bm25QueryRequest {
            k: 5,
            fields: legs.collect(),
            global_doc_count: stats.doc_count,
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation,
            ..Default::default()
        }),
        phrase_leg: 1,
        phrase_term_weights: weights,
    }
}

/// Open a stream with `first`; its certificate or its refusal.
async fn open(client: &mut Client, first: Down) -> Result<Bm25StreamCompletion, Status> {
    let first = Bm25QueryStreamRequest {
        payload: Some(first),
    };
    let outbound = tokio_stream::iter([first]);
    let mut inbound = client.bm25_query_stream(outbound).await?.into_inner();
    while let Some(message) = inbound.message().await? {
        if let Some(Up::Completion(done)) = message.payload {
            return Ok(done);
        }
    }
    panic!("the stream ended without a certificate or an error");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_phrase_stream_certifies_its_scores_and_refuses_a_malformed_start() {
    let (addr, _node) = shard(0).await;
    let (relay, _, _relay) = start_relay(vec![addr.clone()]).await;
    for addr in [addr, relay] {
        let mut client = Client::connect(addr).await.unwrap();
        let phrase = phrase_query(&mut client, vec![1.0, 2.0]).await;
        let unary = client.bm25_phrase_query(phrase.clone()).await.unwrap();
        let done = open(&mut client, Down::PhraseStart(phrase.clone())).await;
        let done = done.unwrap();
        assert!(done.certified());
        // In a stream the certificate says which shards stand behind it.
        let unary = unary.into_inner();
        assert_eq!(done.coverage, unary.coverage);
        let scored = Bm25QueryResponse {
            coverage: None,
            ..unary
        };
        assert_eq!(done.response, Some(scored));

        // Another weighting is another score space, and so is no phrase.
        let fingerprint = done.scoring_fingerprint;
        let reweighed = phrase_query(&mut client, vec![1.0, 3.0]).await;
        let reweighed = open(&mut client, Down::PhraseStart(reweighed)).await;
        assert_ne!(reweighed.unwrap().scoring_fingerprint, fingerprint);
        let plain = open(&mut client, Down::Start(phrase.query.clone().unwrap())).await;
        assert_ne!(plain.unwrap().scoring_fingerprint, fingerprint);

        let no_query = Bm25PhraseQueryRequest {
            query: None,
            ..phrase.clone()
        };
        let short = phrase_query(&mut client, vec![1.0]).await;
        let negative = phrase_query(&mut client, vec![1.0, -2.0]).await;
        let outside = Bm25PhraseQueryRequest {
            phrase_leg: 2,
            ..phrase.clone()
        };
        let mut nan_floor = phrase;
        nan_floor.query.as_mut().unwrap().min_score = f32::NAN;
        for (first, says) in [
            (Down::PhraseStart(no_query), "missing its BM25 query"),
            (Down::PhraseStart(short), "must be parallel"),
            (Down::PhraseStart(negative), "finite and non-negative"),
            (Down::PhraseStart(outside), "outside 2 BM25 fields"),
            (Down::PhraseStart(nan_floor), "min_score must be finite"),
            (Down::FloorUpdate(FloorUpdate { floor: 1.0 }), "first Bm25"),
        ] {
            let refusal = open(&mut client, first).await.unwrap_err();
            assert_eq!(refusal.code(), Code::InvalidArgument, "{refusal}");
            assert!(refusal.message().contains(says), "{refusal}");
        }
    }
}
