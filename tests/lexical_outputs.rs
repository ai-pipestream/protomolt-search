//! Score stages, statistics, distinct counts and projections on every
//! lexical route: one field, a phrase on either of its payloads, several
//! fields, and a glossary phrase. Each is checked against the columns the
//! corpus was built from, unary and streamed, flat and through relays.

use std::sync::Arc;

use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{start_empty_phrase_node, start_relay};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::projected_value::Value;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddDocumentsRequest, Bm25SearchRequest, Bm25SearchResponse, DocumentField, FacetValue,
    FlushRequest, NamedProjection, NumericValue, PhraseMatch, PhraseSearchRequest, QueryField,
    ScoreOp, ScoreStage,
};
use pipestream_search::phrases::{GlossaryEntry, PhraseIndex};
use tonic::{Code, Request, Status};

#[path = "common/ingest.rs"]
mod ingest;

#[path = "lexical_outputs/by_hand.rs"]
mod by_hand;

const SHARDS: usize = 3;
const ROWS: usize = 200;
const ALL: u32 = (SHARDS * ROWS) as u32;
const WEIGHT: f64 = 0.5;

type Server = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

fn phrase_index() -> Arc<PhraseIndex> {
    let entries = [("nyc", "New York City"), ("new-york", "New York")];
    let entries = entries.map(|(id, term)| GlossaryEntry {
        id: id.into(),
        term: term.into(),
    });
    Arc::new(PhraseIndex::new(entries.into(), "phrases".into(), None, true, false).unwrap())
}

fn mixed(row: u64) -> u64 {
    (row + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40
}

fn body(row: u64) -> String {
    const PARTS: [&str; 4] = ["new york city", "new york", "york new", "new old york"];
    let mut words = vec!["food"];
    for (at, part) in PARTS.iter().enumerate() {
        if mixed(row) >> (2 * at) & 1 == 0 {
            words.push(part);
        }
    }
    words.join(" plain ")
}

fn title(row: u64) -> String {
    let york = mixed(row) >> 9 & 1 == 0;
    if york { "york" } else { "food" }.into()
}

/// Every fifth row has no year.
fn year(row: u64) -> Option<f64> {
    (!row.is_multiple_of(5)).then(|| (mixed(row) % 37) as f64)
}

fn court(row: u64) -> String {
    format!("court-{}", mixed(row) % 7)
}

async fn shard(at: usize) -> (String, Server) {
    let config = NodeConfig {
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        bm25_fields: ["body", "body.bigrams", "title", "phrases"]
            .map(String::from)
            .into(),
        position_fields: vec!["body".into()],
        bigram_fields: vec!["body".into()],
        numeric_fields: vec!["year".into()],
        facet_fields: vec!["court".into()],
        slot_offset: (at * ROWS) as u64,
        ..Default::default()
    };
    let (addr, server) = start_empty_phrase_node(config, phrase_index()).await;
    let rows = (at * ROWS) as u64..((at + 1) * ROWS) as u64;
    let documents = rows.map(|row| AddDocumentsRequest {
        text: body(row),
        analysis: Some(body_spec()),
        fields: vec![DocumentField {
            field: "title".into(),
            text: title(row),
            analysis: Some(body_spec()),
        }],
        numerics: Vec::from_iter(year(row).map(|value| NumericValue {
            field: "year".into(),
            value,
        })),
        facets: vec![FacetValue {
            field: "court".into(),
            value: court(row),
        }],
        ..Default::default()
    });
    ingest::ingest(&addr, documents.collect()).await.unwrap();
    // A sealed segment has the block bounds a scan prunes by; the last shard
    // keeps its rows in the buffer, which has none.
    if at + 1 < SHARDS {
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        client.flush(FlushRequest {}).await.unwrap();
    }
    (addr, server)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Route {
    Body,
    BigramPhrase,
    PositionPhrase,
    Fields,
    Glossary,
}

const ROUTES: [Route; 5] = [
    Route::Body,
    Route::BigramPhrase,
    Route::PositionPhrase,
    Route::Fields,
    Route::Glossary,
];

/// Run `extra` with the text and fields of `route`.
async fn search(
    coordinator: &CoordinatorServiceImpl,
    route: Route,
    extra: Bm25SearchRequest,
) -> Result<Bm25SearchResponse, Status> {
    let request = Bm25SearchRequest {
        text: "new york".into(),
        analysis: Some(body_spec()),
        ..extra
    };
    let phrase = |slop| Bm25SearchRequest {
        phrase: Some(PhraseMatch { slop }),
        ..request.clone()
    };
    let request = match route {
        Route::Glossary => {
            let request = PhraseSearchRequest {
                base: Some(request),
                ..Default::default()
            };
            let answer = SearchService::phrase_search(coordinator, Request::new(request)).await;
            return answer.map(tonic::Response::into_inner);
        }
        Route::Body => request,
        Route::BigramPhrase => phrase(0),
        Route::PositionPhrase => phrase(1),
        Route::Fields => Bm25SearchRequest {
            analysis: None,
            fields: ["body", "title"]
                .map(|field| QueryField {
                    field: field.into(),
                    analysis: Some(body_spec()),
                    weight: if field == "title" { 2.0 } else { 1.0 },
                    ..Default::default()
                })
                .into(),
            ..request
        },
    };
    let answer = SearchService::bm25_search(coordinator, Request::new(request)).await;
    answer.map(tonic::Response::into_inner)
}

struct Fleet {
    coordinators: [(&'static str, CoordinatorServiceImpl); 4],
    _servers: Vec<Server>,
}

async fn fleet() -> Fleet {
    let mut servers = Vec::new();
    let mut addrs = Vec::new();
    for at in 0..SHARDS {
        let (addr, server) = shard(at).await;
        addrs.push(addr);
        servers.push(server);
    }
    let mut relays = Vec::new();
    for children in [&addrs[..2], &addrs[2..]] {
        let (addr, _, server) = start_relay(children.to_vec()).await;
        relays.push(addr);
        servers.push(server);
    }
    let over = |addrs: &[String], stream| {
        CoordinatorServiceImpl::new(addrs.to_vec())
            .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default())
            .with_phrase_index(Some(phrase_index()))
            .with_bm25_stream(stream)
    };
    Fleet {
        coordinators: [
            ("unary", over(&addrs, false)),
            ("streamed", over(&addrs, true)),
            ("unary relays", over(&relays, false)),
            ("streamed relays", over(&relays, true)),
        ],
        _servers: servers,
    }
}

fn signature(answer: &Bm25SearchResponse) -> Vec<(u64, u32)> {
    let hits = answer.hits.iter();
    hits.map(|hit| (hit.doc_id, hit.score.to_bits())).collect()
}

fn add_year() -> Vec<ScoreStage> {
    vec![ScoreStage {
        op: ScoreOp::AddLinear as i32,
        column: "year".into(),
        weight: WEIGHT,
        ..Default::default()
    }]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_score_stage_ranks_every_lexical_route() {
    let fleet = fleet().await;
    for route in ROUTES {
        // The reference: every match's unstaged BM25 sum, the stage applied
        // here, ranked here.
        let (_, unary) = &fleet.coordinators[0];
        let plain = Bm25SearchRequest {
            k: ALL,
            explain: true,
            ..Default::default()
        };
        let plain = search(unary, route, plain).await.unwrap();
        let mut want: Vec<(u64, f32)> = plain
            .hits
            .iter()
            .map(|hit| {
                let sum = hit.explain.as_ref().unwrap().bm25;
                let boost = year(hit.doc_id).map_or(0.0, |year| WEIGHT * year);
                (hit.doc_id, (sum + boost) as f32)
            })
            .collect();
        want.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        assert!(want.len() > 30, "{route:?}: {} matches", want.len());
        assert_ne!(want[0].0, plain.hits[0].doc_id, "{route:?}: reordered");
        for (via, coordinator) in &fleet.coordinators {
            for k in [5, ALL] {
                let staged = Bm25SearchRequest {
                    k,
                    score_stages: add_year(),
                    explain: true,
                    ..Default::default()
                };
                let staged = search(coordinator, route, staged).await.unwrap();
                let want: Vec<(u64, u32)> = want
                    .iter()
                    .take(k as usize)
                    .map(|&(doc, score)| (doc, score.to_bits()))
                    .collect();
                assert_eq!(signature(&staged), want, "{route:?}, {via}, k={k}");
                for hit in &staged.hits {
                    let explain = hit.explain.as_ref().unwrap();
                    let [stage] = explain.stages.as_slice() else {
                        panic!("{route:?}, {via}: {explain:?}");
                    };
                    assert_eq!(stage.present, year(hit.doc_id).is_some());
                    assert_eq!(stage.output as f32, hit.score, "{route:?}, {via}");
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statistics_and_distinct_counts_fold_every_match_of_every_route() {
    let fleet = fleet().await;
    for route in ROUTES {
        let all = Bm25SearchRequest {
            k: ALL,
            ..Default::default()
        };
        let (_, unary) = &fleet.coordinators[0];
        let matches = search(unary, route, all).await.unwrap().hits;
        let years: Vec<f64> = matches.iter().filter_map(|hit| year(hit.doc_id)).collect();
        assert!(years.len() < matches.len(), "{route:?}: some have no year");
        let courts: std::collections::BTreeSet<_> =
            matches.iter().map(|hit| court(hit.doc_id)).collect();
        for (via, coordinator) in &fleet.coordinators {
            for k in [0, 3] {
                let request = Bm25SearchRequest {
                    k,
                    stats_fields: vec!["year".into()],
                    cardinality_fields: vec!["court".into()],
                    ..Default::default()
                };
                let case = format!("{route:?}, {via}, k={k}");
                let answer = search(coordinator, route, request).await;
                if via.contains("relays") {
                    let refusal = answer.unwrap_err();
                    assert_eq!(refusal.code(), Code::Unimplemented, "{case}");
                    assert!(refusal.message().contains("stats_fields"), "{case}");
                    continue;
                }
                let answer = answer.unwrap();
                let [stats] = answer.stats.as_slice() else {
                    panic!("{case}: {:?}", answer.stats);
                };
                assert_eq!(stats.count, years.len() as u64, "{case}");
                assert_eq!(stats.sum, years.iter().sum::<f64>(), "{case}");
                assert_eq!(stats.min, years.iter().copied().fold(f64::MAX, f64::min));
                assert_eq!(stats.max, years.iter().copied().fold(0.0, f64::max));
                assert_eq!(answer.cardinality.len(), 1, "{case}");
                let distinct = answer.cardinality[0].cardinality;
                assert_eq!(distinct, courts.len() as u64, "{case}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn projections_ride_the_hits_of_every_route() {
    let fleet = fleet().await;
    let projections: Vec<NamedProjection> = [("doubled", "year * 2.0"), ("court", "court")]
        .map(|(name, expression)| NamedProjection {
            name: name.into(),
            expression: expression.into(),
        })
        .into();
    for route in ROUTES {
        for (via, coordinator) in &fleet.coordinators {
            let request = |projections| Bm25SearchRequest {
                k: 40,
                projections,
                ..Default::default()
            };
            let plain = search(coordinator, route, request(Vec::new())).await;
            let answer = search(coordinator, route, request(projections.clone())).await;
            let answer = answer.unwrap();
            assert_eq!(signature(&answer), signature(&plain.unwrap()));
            assert!(answer.hits.iter().any(|hit| year(hit.doc_id).is_none()));
            for hit in &answer.hits {
                let row: Vec<_> = hit.projected.iter().map(|p| p.value.clone()).collect();
                let want = [
                    year(hit.doc_id).map(|year| Value::DoubleValue(year * 2.0)),
                    Some(Value::StringValue(court(hit.doc_id))),
                ];
                assert_eq!(row, want, "{route:?}, {via}, row {}", hit.doc_id);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_no_shard_has_is_refused_by_name_on_every_route() {
    let fleet = fleet().await;
    let stage = ScoreStage {
        column: "yaer".into(),
        ..add_year().remove(0)
    };
    let projection = NamedProjection {
        name: "typo".into(),
        expression: "yaer".into(),
    };
    let asks = [
        Bm25SearchRequest {
            score_stages: vec![stage],
            ..Default::default()
        },
        Bm25SearchRequest {
            stats_fields: vec!["yaer".into()],
            ..Default::default()
        },
        Bm25SearchRequest {
            cardinality_fields: vec!["yaer".into()],
            ..Default::default()
        },
        Bm25SearchRequest {
            projections: vec![projection],
            ..Default::default()
        },
        // A stage must say what it does.
        Bm25SearchRequest {
            score_stages: vec![ScoreStage {
                column: "yaer".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    ];
    for route in ROUTES {
        for (via, coordinator) in &fleet.coordinators {
            for (at, ask) in asks.iter().enumerate() {
                let ask = Bm25SearchRequest {
                    k: 5,
                    ..ask.clone()
                };
                // A relay folds neither statistics nor distinct counts.
                let folds = !ask.stats_fields.is_empty() || !ask.cardinality_fields.is_empty();
                let code = if folds && via.contains("relays") {
                    Code::Unimplemented
                } else {
                    Code::InvalidArgument
                };
                let refusal = search(coordinator, route, ask).await.unwrap_err();
                let case = format!("{route:?}, {via}, ask {at}: {refusal}");
                assert_eq!(refusal.code(), code, "{case}");
                if at < 4 {
                    assert!(refusal.message().contains("yaer"), "{case}");
                }
            }
        }
    }
}
