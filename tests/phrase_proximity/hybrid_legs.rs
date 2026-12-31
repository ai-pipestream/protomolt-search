//! A phrase on the lexical leg of every hybrid strategy, against the two
//! single leaves fused by hand.

use common::{fit_calibration, unit_vectors};
use pipestream_search::fusion::{rrf_fuse, Leg};
use pipestream_search::harness::{seeded_index, start_node, start_relay, stated_embedding};
use pipestream_search::pb::selection_score_strategy::Strategy;
use pipestream_search::pb::{
    AddVectorsRequest, BlendScore, CascadeScore, CompositeSearchStrategy, DecomposedScore,
    DenseExecutionMode, FusionMode, HybridLegOptions, HybridSearchRequest, QueryResponse, RrfScore,
    SelectionOperator, SelectionScoreStrategy, TermPrefix,
};

use super::*;

const DIM: usize = 16;
pub(super) const EXHAUSTIVE: i32 = DenseExecutionMode::Exhaustive as i32;
const RRF_K: f32 = 10.0;
const DENSE_WEIGHT: f32 = 0.75;
const LEXICAL_WEIGHT: f32 = 1.5;
const PHRASES: [(&str, u32); 4] = [
    ("new york", 0),
    ("new york", 1),
    ("new york city", 0),
    ("dog city", 0),
];

pub(super) type Server = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// A two-shard fleet, the same shards behind a relay, and one node over the
/// same corpus, each row with a vector.
pub(super) struct VectorFleet {
    pub(super) coordinators: Vec<(&'static str, CoordinatorServiceImpl)>,
    handles: Vec<Server>,
}

impl VectorFleet {
    pub(super) fn stop(self) {
        for handle in self.handles {
            handle.abort();
        }
    }
}

pub(super) fn coordinator(addrs: Vec<String>) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs).with_bm25(
        Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        Default::default(),
    )
}

/// A node over documents `rows` and their vectors, with `config`'s payloads.
pub(super) async fn vector_node(
    rows: std::ops::Range<usize>,
    config: NodeConfig,
) -> (String, Server) {
    let corpus = unit_vectors(CORPUS.len(), DIM, 0x0509_0001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let config = NodeConfig {
        vector_embedding: stated_embedding(pipestream_search::harness::TEST_MODEL, DIM)
            .vector_embedding,
        ..config
    };
    let (addr, handle) = start_node(seeded_index(DIM, 4, &shift, &scale), config).await;
    ingest_pairs(&addr, &CORPUS[rows.clone()], Some(body_spec())).await;
    let vectors = corpus[rows.start * DIM..rows.end * DIM].to_vec();
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    pipestream_search::harness::add_vectors(
        &client,
        tokio_stream::iter([AddVectorsRequest::vectors_only(
            vectors,
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    (addr, handle)
}

pub(super) async fn vector_fleet() -> VectorFleet {
    let config = |offset: usize| proximity_config(offset as u64, NATIVE_ANALYSIS_BACKEND);
    let (a, ha) = vector_node(0..SPLIT, config(0)).await;
    let (b, hb) = vector_node(SPLIT..CORPUS.len(), config(SPLIT)).await;
    let (whole, hw) = vector_node(0..CORPUS.len(), config(0)).await;
    let (relay, _, hr) = start_relay(vec![a.clone(), b.clone()]).await;
    VectorFleet {
        coordinators: vec![
            ("fleet", coordinator(vec![a, b])),
            ("relay", coordinator(vec![relay])),
            ("monolith", coordinator(vec![whole])),
        ],
        handles: vec![ha, hb, hw, hr],
    }
}

pub(super) fn leaf(text: &str, slop: u32) -> LexicalQuery {
    LexicalQuery {
        text: text.into(),
        analysis: Some(body_spec()),
        phrase: Some(PhraseMatch { slop }),
        ..Default::default()
    }
}

pub(super) fn query_vector() -> Vec<f32> {
    unit_vectors(1, DIM, 0x0509_0002)
}

pub(super) fn strategies() -> [(&'static str, Strategy); 4] {
    let (dense_weight, lexical_weight) = (Some(DENSE_WEIGHT), Some(LEXICAL_WEIGHT));
    [
        (
            "rrf",
            Strategy::Rrf(RrfScore {
                rrf_k: RRF_K,
                dense_weight,
                lexical_weight,
            }),
        ),
        (
            "blend",
            Strategy::ScoreBlend(BlendScore {
                dense_weight,
                lexical_weight,
                ..Default::default()
            }),
        ),
        (
            "decomposed",
            Strategy::Decomposed(DecomposedScore {
                dense_weight,
                lexical_weight,
            }),
        ),
        (
            "cascade",
            Strategy::Cascade(CascadeScore {
                gate_id: "dense".into(),
            }),
        ),
    ]
}

/// `strategy` over the dense leaf and `lexical`.
pub(super) fn composite(strategy: Strategy, lexical: LexicalQuery) -> CompositeSearchStrategy {
    let operator = match strategy {
        Strategy::Cascade(_) => SelectionOperator::Unspecified,
        _ => SelectionOperator::Or,
    };
    let lexical = SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "lexical".into(),
            query: Some(search_query::Query::Lexical(lexical)),
        })),
    };
    CompositeSearchStrategy {
        operator: operator as i32,
        clauses: vec![
            common::dense_selection("dense", query_vector(), EXHAUSTIVE, 0),
            lexical,
        ],
        scoring: Some(SelectionScoreStrategy {
            strategy: Some(strategy),
        }),
    }
}

pub(super) async fn hybrid(
    coordinator: &CoordinatorServiceImpl,
    strategy: Strategy,
    lexical: LexicalQuery,
    k: u32,
) -> Result<QueryResponse, tonic::Status> {
    let composite = composite(strategy, lexical);
    let request = QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Composite(composite)),
        }),
        ..Default::default()
    };
    SearchService::query(coordinator, Request::new(request))
        .await
        .map(|response| response.into_inner())
}

/// Every document's vector score, best first, from the single dense leaf.
pub(super) async fn dense_leg(coordinator: &CoordinatorServiceImpl) -> Vec<(u64, f64)> {
    let k = CORPUS.len() as u32;
    let request = common::dense_query_request(k, "dense", query_vector(), EXHAUSTIVE);
    let response = SearchService::query(coordinator, Request::new(request)).await;
    let hits = response.unwrap().into_inner().hits;
    assert_eq!(hits.len(), CORPUS.len());
    hits.iter()
        .map(|hit| (hit.doc_id, f64::from(hit.score)))
        .collect()
}

/// The phrase's documents and scores, best first, from the single leaf.
async fn phrase_leg(
    coordinator: &CoordinatorServiceImpl,
    text: &str,
    slop: u32,
) -> Vec<(u64, f64)> {
    let response = bm25(coordinator, phrase_request(text, slop)).await;
    let hits = response.hits.iter();
    hits.map(|hit| (hit.doc_id, f64::from(hit.score))).collect()
}

fn score_of(leg: &[(u64, f64)], doc: u64) -> Option<f64> {
    leg.iter().find(|hit| hit.0 == doc).map(|hit| hit.1)
}

/// The full ranking a strategy defines over the two legs, or `None` for the
/// blend, whose normalization its own tests hold to a formula.
pub(super) fn expected(
    name: &str,
    dense: &[(u64, f64)],
    phrase: &[(u64, f64)],
) -> Option<Vec<(u64, f32)>> {
    let (dense_weight, lexical_weight) = (f64::from(DENSE_WEIGHT), f64::from(LEXICAL_WEIGHT));
    let rank = |score: &dyn Fn(f64, f64) -> (f64, f64)| {
        let mut ranked: Vec<(u64, (f64, f64))> = dense
            .iter()
            .map(|&(doc, v)| (doc, score(v, score_of(phrase, doc).unwrap_or(0.0))))
            .collect();
        ranked.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap().then(a.0.cmp(&b.0)));
        ranked
            .into_iter()
            .map(|(doc, score)| (doc, score.0 as f32))
            .collect()
    };
    match name {
        "rrf" => {
            let leg = |hits: &[(u64, f64)], weight| Leg {
                hits: hits.to_vec(),
                weight,
            };
            let legs = [leg(dense, dense_weight), leg(phrase, lexical_weight)];
            let fused = rrf_fuse(&legs, f64::from(RRF_K), CORPUS.len());
            Some(
                fused
                    .iter()
                    .map(|hit| (hit.doc_id, hit.fused_score as f32))
                    .collect(),
            )
        }
        "decomposed" => Some(rank(&|v, b| (dense_weight * v + lexical_weight * b, 0.0))),
        "cascade" => Some(rank(&|v, b| (b, v))),
        _ => None,
    }
}

pub(super) fn ranking(response: &QueryResponse) -> Vec<(u64, f32)> {
    let hits = response.hits.iter();
    hits.map(|hit| (hit.doc_id, hit.score)).collect()
}

/// A document's phrase score as the answer reports it: a cascade and the
/// fused strategies' lexical signal.
pub(super) fn lexical_signals(response: &QueryResponse) -> Vec<(u64, f64)> {
    let mut signals: Vec<(u64, f64)> = response
        .hits
        .iter()
        .flat_map(|hit| {
            let lexical = hit.signals.iter().filter(|signal| signal.id == "lexical");
            lexical.map(|signal| (hit.doc_id, f64::from(signal.score)))
        })
        .filter(|signal| signal.1 != 0.0)
        .collect();
    signals.sort_by_key(|signal| signal.0);
    signals
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_strategy_fuses_the_phrase_leg_of_the_single_leaf() {
    let fleet = vector_fleet().await;
    let all = CORPUS.len() as u32;
    let mut blends = Vec::new();
    for (place, coordinator) in &fleet.coordinators {
        let dense = dense_leg(coordinator).await;
        for (text, slop) in PHRASES {
            let phrase = phrase_leg(coordinator, text, slop).await;
            let mut by_doc = phrase.clone();
            by_doc.sort_by_key(|hit| hit.0);
            for (name, strategy) in strategies() {
                let case = format!("{name} {text:?} slop {slop} on {place}");
                let answer = hybrid(coordinator, strategy, leaf(text, slop), all).await;
                let answer = answer.unwrap();
                assert_eq!(answer.hits.len(), CORPUS.len(), "{case}");
                assert_eq!(lexical_signals(&answer), by_doc, "{case}");
                match expected(name, &dense, &phrase) {
                    Some(expected) => assert_eq!(ranking(&answer), expected, "{case}"),
                    None => blends.push(((text, slop), ranking(&answer))),
                }
            }
        }
    }
    // The blend answers alike on every layout.
    let (first, others) = blends.split_at(PHRASES.len());
    for (index, blend) in others.iter().enumerate() {
        assert_eq!(blend, &first[index % PHRASES.len()]);
    }
    fleet.stop();
}

/// Below the corpus depth the lexical leg is cut at `k`, and the exact
/// strategies score what it left out by the close-out: a document whose
/// terms match without the window must score 0 there too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_exact_strategies_hold_the_window_at_every_depth() {
    let fleet = vector_fleet().await;
    for (place, coordinator) in &fleet.coordinators {
        let dense = dense_leg(coordinator).await;
        for (text, slop) in PHRASES {
            let phrase = phrase_leg(coordinator, text, slop).await;
            for (name, strategy) in strategies() {
                for k in 1..=CORPUS.len() {
                    let ranked = match name {
                        "decomposed" => expected(name, &dense, &phrase),
                        // The vector leg admits its best `k`; the phrase ranks them.
                        "cascade" => expected(name, &dense[..k], &phrase),
                        _ => continue,
                    };
                    let answer = hybrid(coordinator, strategy.clone(), leaf(text, slop), k as u32)
                        .await
                        .unwrap();
                    assert_eq!(
                        ranking(&answer),
                        ranked.unwrap()[..k],
                        "{name} {text:?} slop {slop} k={k} on {place}"
                    );
                }
            }
        }
    }
    fleet.stop();
}

fn hybrid_request(text: &str, slop: u32, mode: FusionMode) -> HybridSearchRequest {
    let mut legs = HybridLegOptions {
        rrf_k: RRF_K,
        ..Default::default()
    };
    legs.set_fusion_mode(mode);
    HybridSearchRequest {
        text: text.into(),
        vector: query_vector(),
        k: CORPUS.len() as u32,
        analysis: Some(body_spec()),
        legs: Some(legs),
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        phrase: Some(PhraseMatch { slop }),
        ..Default::default()
    }
}

/// Shard-local fusion takes the phrase on each shard's own lexical leg.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_level_fusion_gates_each_shards_lexical_leg() {
    let fleet = vector_fleet().await;
    let (_, coordinator) = &fleet.coordinators[0];
    for (text, slop) in PHRASES {
        let phrase = phrase_leg(coordinator, text, slop).await;
        let request = hybrid_request(text, slop, FusionMode::TwoLevel);
        let answer = SearchService::hybrid_search(coordinator, Request::new(request)).await;
        let hits = answer.unwrap().into_inner().hits;
        assert_eq!(hits.len(), CORPUS.len(), "{text:?} slop {slop}");
        for hit in hits {
            let held = score_of(&phrase, hit.doc_id);
            assert_eq!(hit.bm25_rank.is_some(), held.is_some(), "{text:?} {slop}");
            assert_eq!(f64::from(hit.bm25_score), held.unwrap_or(0.0));
        }
    }
    fleet.stop();
}

/// The lexical leg at weight 0 is not run, phrase and all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phrase_on_a_disabled_leg_scores_nothing() {
    let fleet = vector_fleet().await;
    let (_, coordinator) = &fleet.coordinators[0];
    let dense = dense_leg(coordinator).await;
    let strategy = Strategy::Rrf(RrfScore {
        rrf_k: RRF_K,
        lexical_weight: Some(0.0),
        ..Default::default()
    });
    let answer = hybrid(coordinator, strategy, leaf("new york", 1), 7).await;
    let answer = answer.unwrap();
    let order: Vec<u64> = ranking(&answer).iter().map(|hit| hit.0).collect();
    assert_eq!(order, dense.iter().map(|hit| hit.0).collect::<Vec<_>>());
    assert_eq!(lexical_signals(&answer), []);
    fleet.stop();
}

pub(super) fn assert_refused(refused: Result<impl std::fmt::Debug, tonic::Status>, names: &str) {
    let refused = refused.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused}");
    assert!(refused.message().contains(names), "{refused}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_hybrid_phrase_cannot_carry_is_refused_by_name() {
    let fleet = vector_fleet().await;
    let (_, coordinator) = &fleet.coordinators[0];
    let request = HybridSearchRequest {
        pre_analyzed_terms: vec!["new".into(), "york".into()],
        ..hybrid_request("new york", 0, FusionMode::GlobalRank)
    };
    let refused = SearchService::hybrid_search(coordinator, Request::new(request)).await;
    assert_refused(refused, "pre_analyzed_terms");
    let request = HybridSearchRequest {
        pre_analyzed_terms: vec!["new".into(), "york".into()],
        prefixes: vec![TermPrefix::default()],
        phrase: None,
        ..hybrid_request("new york", 0, FusionMode::GlobalRank)
    };
    let refused = SearchService::hybrid_search(coordinator, Request::new(request)).await;
    assert_refused(refused, "whole term list");
    fleet.stop();
}

/// Shard B holds bigrams alone, then neither payload: the phrase is served
/// where every shard can check it, and refused otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_phrase_needs_its_payload_on_every_shard() {
    for bigrams in [true, false] {
        let mut poorer = proximity_config(SPLIT as u64, NATIVE_ANALYSIS_BACKEND);
        poorer.position_fields.clear();
        if !bigrams {
            poorer.bigram_fields.clear();
            poorer.bm25_fields.retain(|field| field != "body.bigrams");
        }
        let full = proximity_config(0, NATIVE_ANALYSIS_BACKEND);
        let (a, ha) = vector_node(0..SPLIT, full).await;
        let (b, hb) = vector_node(SPLIT..CORPUS.len(), poorer).await;
        let coordinator = coordinator(vec![a, b]);
        for (name, strategy) in strategies() {
            let pair = hybrid(&coordinator, strategy.clone(), leaf("new york", 0), 7).await;
            assert_eq!(pair.is_ok(), bigrams, "{name}: {pair:?}");
            if !bigrams {
                assert_refused(pair, "every shard");
            }
            for (text, slop) in [("new york", 1), ("new york city", 0)] {
                let refused = hybrid(&coordinator, strategy.clone(), leaf(text, slop), 7).await;
                assert_refused(refused, "every shard");
            }
        }
        ha.abort();
        hb.abort();
    }
}
