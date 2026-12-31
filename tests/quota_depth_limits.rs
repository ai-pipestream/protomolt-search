//! Coordinator `--max-k`, variant arm count, and per-request principal `max_k`
//! depth enforcement across hybrid, phrase, variant, and query routes.

mod common;

use common::{fit_calibration, unit_vectors};
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::{
    analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND},
    collections::CollectionSet,
    coordinator::{CoordinatorServiceImpl, MAX_VARIANT_ARMS},
    harness::{embedded_backend_request, start_empty_phrase_node},
    node::NodeConfig,
    pb::{
        diagnostics_service_server::DiagnosticsService, node_service_client::NodeServiceClient,
        search_query, search_service_server::SearchService, search_variant, selection_query, *,
    },
    phrases::{GlossaryEntry, PhraseIndex},
    security::{PrincipalConfig, Principals},
};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::{wrappers::ReceiverStream, StreamExt};
use tonic::{Code, Request, Status};

const DIM: usize = 32;
const CAPPED: &str = "capped-principal-0123456789abcdef";
const ADMIN: &str = "admin-principal-0123456789abcdef0";

struct Fixture {
    coord: CoordinatorServiceImpl,
    qvec: Vec<f32>,
    _handle: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

async fn setup_fixture() -> Fixture {
    let entries = vec![GlossaryEntry {
        id: "court-opinion".into(),
        term: "court opinion".into(),
    }];
    let phrases = Arc::new(PhraseIndex::new(entries, "phrases".into(), None, true, false).unwrap());
    let cfg = NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        bm25_fields: vec!["body".into(), "phrases".into()],
        ..Default::default()
    };
    let (addr, handle) = start_empty_phrase_node(cfg, phrases.clone()).await;
    let corpus = unit_vectors(6, DIM, 0x4090_1234);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    client.configure_vector_backend(backend).await.unwrap();
    let (doc_tx, doc_rx) = mpsc::channel(8);
    for i in 0..6 {
        doc_tx
            .send(AddDocumentsRequest {
                text: format!("court opinion precedent document {i}"),
                analysis: Some(body_spec()),
                ..Default::default()
            })
            .await
            .unwrap();
    }
    drop(doc_tx);
    client
        .add_documents(ReceiverStream::new(doc_rx))
        .await
        .unwrap();
    let (vec_tx, vec_rx) = mpsc::channel(2);
    vec_tx
        .send(AddVectorsRequest::vectors_only(
            corpus.clone(),
            DIM as u32,
            TEST_MODEL,
        ))
        .await
        .unwrap();
    drop(vec_tx);
    pipestream_search::harness::add_vectors(&client, ReceiverStream::new(vec_rx))
        .await
        .unwrap();
    let coord = CoordinatorServiceImpl::new(vec![addr])
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_phrase_index(Some(phrases));
    Fixture {
        coord,
        qvec: corpus[..DIM].to_vec(),
        _handle: handle,
    }
}

fn capped_set(coord: &CoordinatorServiceImpl, coord_max: u32, user_max: u32) -> CollectionSet {
    let cfgs = [
        PrincipalConfig {
            name: "capped".into(),
            token: CAPPED.into(),
            max_k: user_max,
            ..Default::default()
        },
        PrincipalConfig {
            name: "admin".into(),
            token: ADMIN.into(),
            admin: true,
            ..Default::default()
        },
    ];
    let actions = [AccessAction::Search, AccessAction::Admin];
    let policy = common::access_policy(&["capped", "admin"], &[""], &actions);
    let principals = Principals::from_configs(&cfgs)
        .unwrap()
        .with_policy(policy)
        .unwrap();
    CollectionSet::single(coord.clone().with_max_k(coord_max)).with_principals(Arc::new(principals))
}

fn authed<T>(msg: T, token: &str) -> Request<T> {
    let mut req = Request::new(msg);
    req.metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    req
}

fn bm25_req(k: u32) -> Bm25SearchRequest {
    Bm25SearchRequest {
        text: "court opinion".into(),
        k,
        analysis: Some(body_spec()),
        ..Default::default()
    }
}

fn rrf_legs(leg_k: u32, rrf_k: f32) -> HybridLegOptions {
    HybridLegOptions {
        fusion_mode: FusionMode::GlobalRank as i32,
        leg_k,
        rrf_k,
        ..Default::default()
    }
}

fn hybrid_req(qvec: &[f32], k: u32, legs: Option<HybridLegOptions>) -> HybridSearchRequest {
    HybridSearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        text: "court opinion".into(),
        vector: qvec.to_vec(),
        k,
        analysis: Some(body_spec()),
        legs,
        ..Default::default()
    }
}

fn variant_pair(k: u32, hybrid: HybridSearchRequest) -> VariantSearchRequest {
    VariantSearchRequest {
        k,
        variants: vec![
            SearchVariant {
                label: "bm25".into(),
                query: Some(search_variant::Query::Bm25(bm25_req(0))),
            },
            SearchVariant {
                label: "hybrid-arm".into(),
                query: Some(search_variant::Query::Hybrid(hybrid)),
            },
        ],
        ..Default::default()
    }
}

fn lexical_leaf(id: &str, text: &str, analysis: Option<AnalysisSpec>) -> SearchQuery {
    SearchQuery {
        id: id.into(),
        query: Some(search_query::Query::Lexical(LexicalQuery {
            text: text.into(),
            analysis,
            ..Default::default()
        })),
    }
}

fn boosted_query(k: u32, selection_k: u32, window: u32) -> QueryRequest {
    let main = lexical_leaf("main", "court", Some(body_spec()));
    QueryRequest {
        k,
        selection_k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(main)),
        }),
        boosts: vec![BoostQuery {
            query: Some(lexical_leaf("boost", "opinion", None)),
            window,
            base_weight: 1.0,
            boost_weight: 1.0,
        }],
        ..Default::default()
    }
}

fn assert_quota_refused(err: Status, principal: &str, max_k: u32) {
    assert_eq!(err.code(), Code::ResourceExhausted, "{}", err.message());
    let cap = format!("max_k={max_k}");
    assert!(
        err.message().contains(principal) && err.message().contains(&cap),
        "expected {principal:?} and {cap} in {:?}",
        err.message()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hybrid_and_variant_enforce_coordinator_max_k_and_rrf_k_bounds() {
    let f = setup_fixture().await;
    let capped = f.coord.clone().with_max_k(100);

    let ok_req = hybrid_req(&f.qvec, 10, Some(rrf_legs(100, 60.0)));
    let ok = SearchService::hybrid_search(&capped, Request::new(ok_req))
        .await
        .unwrap();
    assert!(!ok.into_inner().hits.is_empty());

    let over_req = hybrid_req(&f.qvec, 10, Some(rrf_legs(101, 60.0)));
    let err = SearchService::hybrid_search(&capped, Request::new(over_req))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("leg_k=101") && err.message().contains("max_k=100"));

    let vreq = variant_pair(10, hybrid_req(&f.qvec, 0, Some(rrf_legs(101, 60.0))));
    let verr = SearchService::variant_search(&capped, Request::new(vreq))
        .await
        .unwrap_err();
    assert_eq!(verr.code(), Code::InvalidArgument);
    assert!(verr.message().contains("leg_k=101") && verr.message().contains("max_k=100"));

    for bad_rrf in [-1.0, f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        for mode in [FusionMode::Cascade, FusionMode::GlobalRank] {
            let mut legs = rrf_legs(10, bad_rrf);
            legs.fusion_mode = mode as i32;
            let req = hybrid_req(&f.qvec, 10, Some(legs));
            let bad = SearchService::hybrid_search(&capped, Request::new(req))
                .await
                .unwrap_err();
            assert_eq!(bad.code(), Code::InvalidArgument);
            assert!(bad.message().contains("rrf_k"), "{}", bad.message());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hybrid_default_leg_k_caps_at_coordinator_max_k_without_overflow() {
    let f = setup_fixture().await;
    for (max_k, rrf_k, expected_leg_k) in [(20, 0.0, 20), (100, 1e30, 100)] {
        let coord = f.coord.clone().with_max_k(max_k);
        let mut req = hybrid_req(&f.qvec, 10, Some(rrf_legs(0, rrf_k)));
        req.debug = true;
        let resp = SearchService::hybrid_search(&coord, Request::new(req))
            .await
            .unwrap();
        assert_eq!(resp.into_inner().debug.unwrap().leg_k, expected_leg_k);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn variant_search_caps_arm_count_before_dispatching_any_arm() {
    assert_eq!(MAX_VARIANT_ARMS, 16);
    let f = setup_fixture().await;
    let make_arms = |n: usize| -> Vec<SearchVariant> {
        (0..n)
            .map(|i| SearchVariant {
                label: format!("arm-{i}"),
                query: Some(search_variant::Query::Bm25(bm25_req(0))),
            })
            .collect()
    };

    let ok_req = VariantSearchRequest {
        k: 4,
        variants: make_arms(MAX_VARIANT_ARMS),
        ..Default::default()
    };
    let at_cap = SearchService::variant_search(&f.coord, Request::new(ok_req))
        .await
        .unwrap();
    assert_eq!(at_cap.into_inner().results.len(), MAX_VARIANT_ARMS);

    let dead = CoordinatorServiceImpl::new(vec!["http://127.0.0.1:1".into()]).with_bm25(
        Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        Default::default(),
    );
    let over_cap = VariantSearchRequest {
        k: 10,
        variants: make_arms(MAX_VARIANT_ARMS + 1),
        ..Default::default()
    };
    let err = SearchService::variant_search(&dead, Request::new(over_cap.clone()))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("MAX_VARIANT_ARMS"));

    let set = capped_set(&dead, 1000, 50);
    let set_err = SearchService::variant_search(&set, authed(over_cap, CAPPED))
        .await
        .unwrap_err();
    assert_eq!(set_err.code(), Code::InvalidArgument);
    assert!(set_err.message().contains("MAX_VARIANT_ARMS"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn collection_set_enforces_principal_max_k_on_phrase_hybrid_and_variants() {
    let f = setup_fixture().await;
    let set = capped_set(&f.coord, 1000, 50);

    let ok_phrase = PhraseSearchRequest {
        base: Some(bm25_req(50)),
        ..Default::default()
    };
    let resp = SearchService::phrase_search(&set, authed(ok_phrase, CAPPED))
        .await
        .unwrap();
    assert!(!resp.into_inner().hits.is_empty());
    let recent = set
        .diagnostics()
        .recent_queries(authed(RecentQueriesRequest { limit: 1 }, ADMIN))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        (recent.queries[0].route.as_str(), recent.queries[0].k),
        ("phrase_search", 50)
    );

    for bad_k in [51, 0] {
        let req = PhraseSearchRequest {
            base: Some(bm25_req(bad_k)),
            ..Default::default()
        };
        let err = SearchService::phrase_search(&set, authed(req, CAPPED))
            .await
            .unwrap_err();
        assert_quota_refused(err, "capped", 50);
    }
    let no_base = SearchService::phrase_search(&set, authed(Default::default(), CAPPED))
        .await
        .unwrap_err();
    assert_eq!(no_base.code(), Code::InvalidArgument);

    let ok_h = hybrid_req(&f.qvec, 10, Some(rrf_legs(50, 60.0)));
    assert!(SearchService::hybrid_search(&set, authed(ok_h, CAPPED))
        .await
        .is_ok());
    let mut boosted = hybrid_req(&f.qvec, 10, Some(rrf_legs(20, 60.0)));
    boosted.boost = Some(BoostRescore {
        text: "opinion".into(),
        window: 51,
        ..Default::default()
    });
    for bad_h in [
        hybrid_req(&f.qvec, 10, Some(rrf_legs(51, 60.0))),
        boosted.clone(),
    ] {
        let err = SearchService::hybrid_search(&set, authed(bad_h, CAPPED))
            .await
            .unwrap_err();
        assert_quota_refused(err, "capped", 50);
    }

    let ok_v = variant_pair(10, hybrid_req(&f.qvec, 0, Some(rrf_legs(50, 60.0))));
    assert!(SearchService::variant_search(&set, authed(ok_v, CAPPED))
        .await
        .is_ok());
    for bad_v in [
        variant_pair(10, hybrid_req(&f.qvec, 0, Some(rrf_legs(51, 60.0)))),
        variant_pair(10, boosted),
        variant_pair(0, hybrid_req(&f.qvec, 0, Some(rrf_legs(20, 60.0)))),
    ] {
        let err = SearchService::variant_search(&set, authed(bad_v, CAPPED))
            .await
            .unwrap_err();
        assert_quota_refused(err, "capped", 50);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn collection_set_enforces_principal_max_k_on_query_and_query_stream() {
    let f = setup_fixture().await;
    let set = capped_set(&f.coord, 1000, 50);

    let valid = boosted_query(10, 50, 50);
    assert!(SearchService::query(&set, authed(valid.clone(), CAPPED))
        .await
        .is_ok());
    let sq_ok = QueryStreamRequest {
        query: Some(valid),
        ..Default::default()
    };
    let mut stream = SearchService::query_stream(&set, authed(sq_ok, CAPPED))
        .await
        .unwrap()
        .into_inner();
    assert!(stream.next().await.is_some());

    let boolean_pool = QueryRequest {
        k: 10,
        selection_k: 0,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Boolean(BooleanQuery {
                must: vec![SelectionQuery {
                    node: Some(selection_query::Node::Search(lexical_leaf(
                        "m",
                        "court",
                        Some(body_spec()),
                    ))),
                }],
                ..Default::default()
            })),
        }),
        boosts: vec![BoostQuery {
            query: Some(lexical_leaf("b", "opinion", Some(body_spec()))),
            ..Default::default()
        }],
        ..Default::default()
    };
    for bad_q in [
        boosted_query(10, 51, 20),
        boosted_query(10, 50, 51),
        boosted_query(10, 0, 51),
        boolean_pool,
    ] {
        let err = SearchService::query(&set, authed(bad_q.clone(), CAPPED))
            .await
            .unwrap_err();
        assert_quota_refused(err, "capped", 50);
        let sq = QueryStreamRequest {
            query: Some(bad_q),
            ..Default::default()
        };
        let serr = match SearchService::query_stream(&set, authed(sq, CAPPED)).await {
            Ok(_) => panic!("expected over-quota query_stream refusal"),
            Err(err) => err,
        };
        assert_quota_refused(serr, "capped", 50);
    }
}
