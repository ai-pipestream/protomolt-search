//! Integration tests for Stage-2 `turbo_rerank` explain provenance,
//! `QueryRequest.highlight` validation and snippet scoping, and `f32`
//! wire-score tie-breaking with post-sort `highlight_top_k`.
#![cfg(feature = "net")]

use pipestream_search::harness::TEST_MODEL;
use std::sync::Arc;

use pipestream_search::analyzer::RemoteClient;
use pipestream_search::{
    analyzer::{body_spec, TURBO_ANALYSIS_BACKEND},
    coordinator::CoordinatorServiceImpl,
    harness::{
        embedded_backend_request, fit_calibration, mock_analysis::start_mock_analysis, unit_vectors,
    },
    link::NodeLink,
    node::{NodeConfig, NodeServiceImpl},
    pb::{search_service_server::SearchService, *},
    turbo_bridge::rerank::{
        rerank_and_highlight_shortlist, RerankBackend, RerankCandidate, RerankSpec,
    },
};
use tonic::{Code, Request};
use turbo_client::{RemoteEndpointConfig, RemotePriority};

const DIM: usize = 32;
const QUERY_TEXT: &str = "maritime appellate constitutional jurisdiction";
const DOCS: [&str; 6] = [
    "Zebra industrial boiler valve pressure inspection log.",
    "Zebra introductory docket. The appellate court affirmed constitutional jurisdiction over maritime appeals.",
    "Zebra municipal street lighting maintenance schedule for regional districts.",
    "Zebra agricultural grain elevator storage inventory and maritime shipping.",
    "Zebra appellate jurisdiction brief on constitutional review.",
    "Zebra regional plant safety checklist for boiler inspections.",
];

async fn build_cluster() -> (CoordinatorServiceImpl, Vec<f32>) {
    let vectors = unit_vectors(DOCS.len(), DIM, 0x3980_CAFE);
    let (shift, scale) = fit_calibration(DIM, 4, &vectors);
    let mut nodes = Vec::with_capacity(2);
    for shard in 0..2usize {
        let base = shard * 3;
        let cfg = NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: base as u64,
            analysis_addr: Some(TURBO_ANALYSIS_BACKEND.to_string()),
            sentence_fields: vec!["body".into()],
            integer_fields: vec!["year".into()],
            ..Default::default()
        };
        let node = Arc::new(NodeServiceImpl::new(None, cfg));
        let mut link = NodeLink::local(Arc::clone(&node));
        link.configure_vector_backend(embedded_backend_request(DIM, 4, &shift, &scale))
            .await
            .unwrap();
        let docs = (0..3).map(move |local| AddDocumentsRequest {
            text: DOCS[base + local].to_string(),
            analysis: Some(body_spec()),
            integers: vec![IntegerValue {
                field: "year".into(),
                value: (2020 + base + local) as i64,
            }],
            ..Default::default()
        });
        link.add_documents(tokio_stream::iter(docs)).await.unwrap();
        let slice = vectors[base * DIM..(base + 3) * DIM].to_vec();
        pipestream_search::harness::add_vectors(
            &link,
            tokio_stream::iter([AddVectorsRequest::vectors_only(
                slice, DIM as u32, TEST_MODEL,
            )]),
        )
        .await
        .unwrap();
        nodes.push(node);
    }
    let coord = CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_vector_field("vector", TEST_MODEL)
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.to_string()), Default::default());
    (coord, vectors[..DIM].to_vec())
}

fn calibrated_coord(base: &CoordinatorServiceImpl, top_k: usize) -> CoordinatorServiceImpl {
    let mut spec = RerankSpec::new(RerankBackend::DeterministicCalibrated {
        platt_slope: 2.2,
        platt_intercept: -0.4,
    });
    spec.shortlist_size = 6;
    spec.highlight_top_k = top_k;
    spec.max_snippets_per_candidate = 0;
    base.clone().with_rerank_spec(spec)
}

fn search_sel(id: &str, query: search_query::Query) -> SelectionQuery {
    let sq = SearchQuery {
        id: id.into(),
        query: Some(query),
    };
    SelectionQuery {
        node: Some(selection_query::Node::Search(sq)),
    }
}

fn lexical_sel(text: &str) -> SelectionQuery {
    let q = LexicalQuery {
        text: text.into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    search_sel("lex", search_query::Query::Lexical(q))
}

fn dense_sel(q_vec: &[f32], fp32: bool) -> SelectionQuery {
    let (m, p) = if fp32 {
        (DenseExecutionMode::Balanced, DensePrecisionRequest::Fp32)
    } else {
        (DenseExecutionMode::Exhaustive, DensePrecisionRequest::Auto)
    };
    let q = DenseQuery {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: q_vec.to_vec(),
        execution_mode: m as i32,
        precision: p as i32,
        query_text: QUERY_TEXT.into(),
        ..Default::default()
    };
    search_sel("vec", search_query::Query::Dense(q))
}

fn composite_sel(
    q_vec: &[f32],
    op: SelectionOperator,
    st: selection_score_strategy::Strategy,
) -> SelectionQuery {
    let comp = CompositeSearchStrategy {
        operator: op as i32,
        clauses: vec![
            dense_sel(q_vec, false),
            lexical_sel(&format!("zebra {QUERY_TEXT}")),
        ],
        scoring: Some(SelectionScoreStrategy { strategy: Some(st) }),
    };
    SelectionQuery {
        node: Some(selection_query::Node::Composite(comp)),
    }
}

fn rrf_sel(q_vec: &[f32]) -> SelectionQuery {
    composite_sel(
        q_vec,
        SelectionOperator::Or,
        selection_score_strategy::Strategy::Rrf(RrfScore::default()),
    )
}

fn q_req(sel: SelectionQuery, highlight: Option<HighlightSpec>) -> QueryRequest {
    QueryRequest {
        k: 6,
        selection_k: 6,
        selection: Some(sel),
        highlight,
        ..Default::default()
    }
}

async fn run_ok(coord: &CoordinatorServiceImpl, req: QueryRequest) -> QueryResponse {
    SearchService::query(coord, Request::new(req))
        .await
        .unwrap()
        .into_inner()
}

async fn run_err(coord: &CoordinatorServiceImpl, req: QueryRequest) -> Code {
    SearchService::query(coord, Request::new(req))
        .await
        .unwrap_err()
        .code()
}

fn hspec(mode: i32, max_snippets: u32, max_chars: u32, fields: &[&str]) -> HighlightSpec {
    HighlightSpec {
        mode,
        max_snippets,
        max_chars,
        fields: fields.iter().map(|s| (*s).to_string()).collect(),
    }
}

fn contains_rerank_node(tree: &Explanation) -> bool {
    (tree.description.contains("Stage-2 turbo_rerank")
        && tree.description.contains("raw_logit")
        && !tree.details.is_empty())
        || tree.details.iter().any(contains_rerank_node)
}

async fn assert_explained_matches_plain(coord: &CoordinatorServiceImpl, mut req: QueryRequest) {
    let plain = run_ok(coord, req.clone()).await;
    assert!(plain.executed.contains("turbo_rerank"));
    req.explain = true;
    let mut explained = run_ok(coord, req).await;
    assert_eq!(explained.hits.len(), DOCS.len());
    for hit in &explained.hits {
        let tree = hit.explain.as_ref().expect("explain tree");
        assert_eq!(tree.value, f64::from(hit.score), "doc {}", hit.doc_id);
        assert!(contains_rerank_node(tree), "{tree:?}");
        if let Some(base_dim) = hit.dimensions.iter().find(|d| d.id == "base_dim") {
            let prov = tree.details.last().expect("selection provenance");
            assert_eq!(base_dim.raw, Some(prov.value));
        }
    }
    explained.hits.iter_mut().for_each(|h| h.explain = None);
    assert_eq!(explained.hits, plain.hits);
}

fn sample_scorer() -> CompositeScorer {
    let stage = ScoreStage {
        column: "year".into(),
        op: ScoreOp::AddLinear as i32,
        weight: 0.001,
        ..Default::default()
    };
    let dim =
        |id: &str, w: f64, norm: ScoreNormalization, src: score_signal::Source| ScoreDimension {
            id: id.into(),
            weight: Some(w),
            source: Some(ScoreSignal { source: Some(src) }),
            normalization: norm as i32,
            ..Default::default()
        };
    let base_src = score_signal::Source::Base(true);
    let year_src = score_signal::Source::BoundedValue(stage);
    CompositeScorer {
        operation: CompositeScoreOperation::WeightedSum as i32,
        dimensions: vec![
            dim("base_dim", 0.7, ScoreNormalization::None, base_src),
            dim("year_dim", 0.3, ScoreNormalization::MinMax, year_src),
        ],
    }
}

fn sample_boosts(q_vec: &[f32]) -> [BoostQuery; 2] {
    let mk = |id: &str, q: search_query::Query| BoostQuery {
        query: Some(SearchQuery {
            id: id.into(),
            query: Some(q),
        }),
        window: 4,
        base_weight: 1.0,
        boost_weight: 0.5,
    };
    let lq = LexicalQuery {
        text: "boiler".into(),
        ..Default::default()
    };
    let vq = DenseQuery {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: q_vec.to_vec(),
        ..Default::default()
    };
    [
        mk("b_lex", search_query::Query::Lexical(lq)),
        mk("b_vec", search_query::Query::Dense(vq)),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_trees_match_served_scores_across_reranked_routes_boosts_and_scorers() {
    use selection_score_strategy::Strategy as St;
    let (base, q_vec) = build_cluster().await;
    let coord = calibrated_coord(&base, 2);
    let blend = St::ScoreBlend(BlendScore::default());
    let decomp = St::Decomposed(DecomposedScore::default());
    let cascade = St::Cascade(CascadeScore {
        gate_id: "vec".into(),
    });
    let shapes = [
        lexical_sel(&format!("zebra {QUERY_TEXT}")),
        dense_sel(&q_vec, false),
        dense_sel(&q_vec, true),
        rrf_sel(&q_vec),
        composite_sel(&q_vec, SelectionOperator::Or, blend),
        composite_sel(&q_vec, SelectionOperator::Or, decomp),
        composite_sel(&q_vec, SelectionOperator::Unspecified, cascade),
    ];
    let [b_lex, b_vec] = sample_boosts(&q_vec);
    let scorer = sample_scorer();
    for sel in shapes {
        let req = q_req(sel, None);
        assert_explained_matches_plain(&coord, req.clone()).await;
        for b in [&b_lex, &b_vec] {
            let mut boosted = req.clone();
            boosted.boosts = vec![b.clone()];
            assert_explained_matches_plain(&coord, boosted).await;
        }
        let mut scored = req;
        scored.scorer = Some(scorer.clone());
        assert_explained_matches_plain(&coord, scored).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reranked_highlight_requires_spec_and_validates_plan_and_fields() {
    let (base, q_vec) = build_cluster().await;
    let coord = calibrated_coord(&base, 2);
    let rrf = rrf_sel(&q_vec);
    let bad_specs = [
        hspec(99, 0, 0, &[]),
        hspec(0, 65, 0, &[]),
        hspec(0, 0, 8, &[]),
        hspec(0, 0, 5000, &[]),
        hspec(0, 0, 0, &[""]),
        hspec(0, 0, 0, &["body", "body"]),
    ];
    for sel in [
        lexical_sel(&format!("zebra {QUERY_TEXT}")),
        dense_sel(&q_vec, false),
        rrf.clone(),
    ] {
        let plain = run_ok(&coord, q_req(sel.clone(), None)).await;
        assert!(plain.hits.iter().all(|h| h.snippets.is_empty()));
        for bad in &bad_specs {
            let code = run_err(&coord, q_req(sel.clone(), Some(bad.clone()))).await;
            assert_eq!(code, Code::InvalidArgument);
        }
    }
    for sel in [dense_sel(&q_vec, false), rrf] {
        let code = run_err(&coord, q_req(sel, Some(hspec(0, 0, 0, &["title"])))).await;
        assert_eq!(code, Code::InvalidArgument);
    }
    let filt = FilterQuery {
        id: "f".into(),
        predicate: Some(filter_query::Predicate::Cel("year >= 2020".into())),
    };
    let browse = SelectionQuery {
        node: Some(selection_query::Node::Filter(filt)),
    };
    let bq = BooleanQuery {
        must: vec![lexical_sel("zebra")],
        ..Default::default()
    };
    let boolean = SelectionQuery {
        node: Some(selection_query::Node::Boolean(bq)),
    };
    for bad_sel in [browse, boolean] {
        let code = run_err(&coord, q_req(bad_sel, Some(HighlightSpec::default()))).await;
        assert_eq!(code, Code::InvalidArgument);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reranked_highlight_honors_plan_and_preserves_lexical_depth_past_top_k() {
    let (base, q_vec) = build_cluster().await;
    let coord = calibrated_coord(&base, 2);
    let win_spec = hspec(HighlightMode::Window as i32, 1, 32, &["body"]);
    for sel in [dense_sel(&q_vec, false), rrf_sel(&q_vec)] {
        let resp = run_ok(&coord, q_req(sel, Some(win_spec.clone()))).await;
        assert_eq!(resp.hits.len(), 6);
        for hit in &resp.hits {
            assert_eq!(hit.snippets.len(), 1);
            assert!(hit.snippets[0].text.len() <= 32);
            assert_eq!(hit.snippets[0].cut, SnippetCut::Window as i32);
            assert_eq!(hit.snippets[0].sentence_index, None);
        }
    }
    let lex_req = q_req(lexical_sel("zebra"), Some(HighlightSpec::default()));
    let lex = run_ok(&coord, lex_req).await;
    assert_eq!(lex.hits.len(), 6);
    for hit in &lex.hits {
        assert!(!hit.snippets.is_empty(), "doc {} lost snippet", hit.doc_id);
        let span = &hit.snippets[0].highlights[0];
        assert_eq!(span.end - span.start, 5);
    }
}

fn cand(doc_id: u64, prior_score: f64, text: &str) -> RerankCandidate {
    RerankCandidate {
        doc_id,
        prior_score,
        text: text.into(),
        sentence_spans: vec![(0, text.len() as u32)],
        lineage_span_start: 0,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sub_ulp_f64_ties_order_by_doc_id_ascending_and_gate_highlight_top_k_post_sort() {
    let sub_ulp = [
        cand(20, 0.8, "Maritime appellate constitutional jurisdiction."),
        cand(10, 0.0, "Unrelated boiler maintenance schedule."),
    ];
    let mut det_spec = RerankSpec::new(RerankBackend::DeterministicCalibrated {
        platt_slope: 4.0,
        platt_intercept: 22.0,
    });
    det_spec.highlight_top_k = 1;
    let det = rerank_and_highlight_shortlist(&det_spec, QUERY_TEXT, &sub_ulp, 0)
        .await
        .unwrap();
    assert!(det[1].calibrated_probability > det[0].calibrated_probability);
    assert!(det[1].raw_logit > det[0].raw_logit);
    assert_eq!(
        (
            det[0].calibrated_probability as f32,
            det[1].calibrated_probability as f32
        ),
        (1.0, 1.0)
    );
    assert_eq!((det[0].doc_id, det[1].doc_id), (10, 20));
    assert_eq!((det[0].snippets.len(), det[1].snippets.len()), (1, 0));

    let (base, q_vec) = build_cluster().await;
    det_spec.shortlist_size = 6;
    let sat = run_ok(
        &base.with_rerank_spec(det_spec),
        q_req(dense_sel(&q_vec, false), None),
    )
    .await;
    let sat_ids: Vec<u64> = sat.hits.iter().map(|h| h.doc_id).collect();
    assert_eq!(sat_ids, vec![0, 1, 2, 3, 4, 5]);
    assert!(sat.hits.iter().all(|h| h.snippets.is_empty()));

    let (mock_addr, mock_srv) = start_mock_analysis().await;
    let cfg = RemoteEndpointConfig::new(mock_addr).with_priority(RemotePriority::Interactive);
    let mut remote_spec = RerankSpec::new(RerankBackend::Remote {
        client: Box::new(RemoteClient::new(cfg)),
        rerank_model: "mock-rerank".into(),
        embed_model: String::new(),
        qa_model: String::new(),
        temperature: 1.0,
    });
    remote_spec.highlight_top_k = 1;
    let ties = [
        cand(20, 0.9, "Maritime appellate jurisdiction."),
        cand(10, 0.1, "Maritime appellate jurisdiction."),
    ];
    let rem = rerank_and_highlight_shortlist(&remote_spec, QUERY_TEXT, &ties, 0)
        .await
        .unwrap();
    assert_eq!((rem[0].doc_id, rem[1].doc_id), (10, 20));
    assert_eq!((rem[0].snippets.len(), rem[1].snippets.len()), (1, 0));
    mock_srv.abort();
}
