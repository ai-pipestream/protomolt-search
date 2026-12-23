//! Integration tests for Stage-2 rerank field grants, fenced fallback document
//! reads, filtered single-lexical highlighting, vector-only depth planning,
//! commensurate Stage-2 score pools, and remote tie-break / indented snippets.
#![cfg(feature = "net")]

use pipestream_search::{
    analyzer::{body_spec, TURBO_ANALYSIS_BACKEND},
    authorization::PolicyAuthority,
    cel::compile_filter,
    collections::CollectionSet,
    coordinator::CoordinatorServiceImpl,
    harness::{
        embedded_backend_request, fit_calibration, mock_analysis::start_mock_analysis, serve_node,
        unit_vectors,
    },
    link::NodeLink,
    node::{NodeConfig, NodeServiceImpl},
    pb::{
        search_query::Query as Sq, search_service_server::SearchService, selection_query::Node, *,
    },
    security::{PrincipalConfig, Principals},
    turbo_bridge::rerank::{
        rerank_and_highlight_shortlist, RerankBackend, RerankCandidate, RerankSpec,
    },
};
use std::sync::Arc;
use tonic::{Code, Request, Status};
use turbo_client::{RemoteClient, RemoteEndpointConfig, RemotePriority};

const DIM: usize = 32;
const QUERY_TEXT: &str = "maritime appellate constitutional jurisdiction";
const TOKEN: &str = "reader-token-0123456789012345";
const DOCS: [&str; 6] = [
    "Zebra industrial boiler valve pressure inspection log.",
    "                                                                Zebra appellate court affirmed constitutional jurisdiction over maritime appeals and federal admiralty dockets.",
    "Zebra municipal street lighting maintenance schedule for regional districts.",
    "Zebra agricultural grain elevator storage inventory and maritime shipping.",
    "Zebra appellate jurisdiction brief on constitutional review.",
    "Zebra regional plant safety checklist for boiler inspections.",
];

struct Cluster {
    coord: CoordinatorServiceImpl,
    nodes: Vec<Arc<NodeServiceImpl>>,
    qvec: Vec<f32>,
}

fn mk_doc(idx: usize) -> AddDocumentsRequest {
    let aud = if idx.is_multiple_of(2) {
        "private"
    } else {
        "public"
    };
    let p = (100 + idx / 2) as u64;
    AddDocumentsRequest {
        text: DOCS[idx].into(),
        analysis: Some(body_spec()),
        integers: vec![IntegerValue {
            field: "year".into(),
            value: (2020 + idx) as i64,
        }],
        facets: vec![FacetValue {
            field: "audience".into(),
            value: aud.into(),
        }],
        lineage: Some(DocLineage {
            parent_id: p,
            group_id: p,
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn build_cluster(extra_textless: usize) -> Cluster {
    let total = DOCS.len() + extra_textless;
    let vectors = unit_vectors(total, DIM, 0x4910_CAFE);
    let (shift, scale) = fit_calibration(DIM, 4, &vectors);
    let mut nodes = Vec::with_capacity(2);
    for (shard, span) in [(0usize, 0..3), (1usize, 3..total)] {
        let base = shard * 3;
        let cfg = NodeConfig {
            slot_offset: base as u64,
            analysis_addr: Some(TURBO_ANALYSIS_BACKEND.into()),
            sentence_fields: vec!["body".into()],
            integer_fields: vec!["year".into()],
            facet_fields: vec!["audience".into()],
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            ..Default::default()
        };
        let node = Arc::new(NodeServiceImpl::new(None, cfg));
        let mut link = NodeLink::local(Arc::clone(&node));
        link.configure_vector_backend(embedded_backend_request(DIM, 4, &shift, &scale))
            .await
            .unwrap();
        link.add_documents(tokio_stream::iter((0..3).map(move |i| mk_doc(base + i))))
            .await
            .unwrap();
        let vslice = vectors[span.start * DIM..span.end * DIM].to_vec();
        link.add_vectors(tokio_stream::iter([AddVectorsRequest {
            vectors: vslice,
            dim: DIM as u32,
            ..Default::default()
        }]))
        .await
        .unwrap();
        nodes.push(node);
    }
    let coord = CoordinatorServiceImpl::with_local_nodes(nodes.clone())
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default());
    Cluster {
        coord,
        nodes,
        qvec: vectors[(total - 1) * DIM..total * DIM].to_vec(),
    }
}

fn with_rerank(c: &CoordinatorServiceImpl, size: usize, field: &str) -> CoordinatorServiceImpl {
    let mut spec = RerankSpec::new(RerankBackend::DeterministicCalibrated {
        platt_slope: 2.2,
        platt_intercept: -0.4,
    });
    (spec.shortlist_size, spec.field) = (size, field.into());
    c.clone().with_rerank_spec(spec)
}

fn lexical_sel(text: &str) -> SelectionQuery {
    let q = Sq::Lexical(LexicalQuery {
        text: text.into(),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    SelectionQuery {
        node: Some(Node::Search(SearchQuery {
            id: "lex".into(),
            query: Some(q),
        })),
    }
}

fn dense_sel(qvec: &[f32], query_text: &str) -> SelectionQuery {
    let q = Sq::Dense(DenseQuery {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: qvec.to_vec(),
        execution_mode: DenseExecutionMode::Exhaustive as i32,
        query_text: query_text.into(),
        ..Default::default()
    });
    SelectionQuery {
        node: Some(Node::Search(SearchQuery {
            id: "vec".into(),
            query: Some(q),
        })),
    }
}

fn and_filtered(cel: &str, inner: SelectionQuery) -> SelectionQuery {
    let f = SelectionQuery {
        node: Some(Node::Filter(FilterQuery {
            id: "f".into(),
            predicate: Some(filter_query::Predicate::Cel(cel.into())),
        })),
    };
    SelectionQuery {
        node: Some(Node::Composite(CompositeSearchStrategy {
            operator: SelectionOperator::And as i32,
            clauses: vec![f, inner],
            scoring: None,
        })),
    }
}

fn q_req(k: u32, selection_k: u32, sel: SelectionQuery) -> QueryRequest {
    QueryRequest {
        k,
        selection_k,
        selection: Some(sel),
        ..Default::default()
    }
}

fn parent_col() -> Option<CollapseSpec> {
    Some(CollapseSpec {
        column: "parent_id".into(),
        inner_hits: 1,
        ..Default::default()
    })
}

async fn q_ok(svc: &CoordinatorServiceImpl, req: QueryRequest) -> QueryResponse {
    SearchService::query(svc, Request::new(req))
        .await
        .unwrap()
        .into_inner()
}

async fn q_err(svc: &CoordinatorServiceImpl, req: QueryRequest) -> Status {
    SearchService::query(svc, Request::new(req))
        .await
        .unwrap_err()
}

async fn auth_res(svc: &CollectionSet, req: QueryRequest) -> Result<QueryResponse, Status> {
    let mut r = Request::new(req);
    r.metadata_mut()
        .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    SearchService::query(svc, r)
        .await
        .map(tonic::Response::into_inner)
}

async fn auth_code(svc: &CollectionSet, req: QueryRequest) -> Code {
    auth_res(svc, req).await.unwrap_err().code()
}

fn authed_set(
    coord: CoordinatorServiceImpl,
    gs: &[(&str, &[FieldAction])],
    vc: Option<&str>,
) -> CollectionSet {
    let grants = gs
        .iter()
        .map(|(f, a)| FieldGrant {
            field: (*f).into(),
            actions: a.iter().map(|x| *x as i32).collect(),
        })
        .collect();
    let vis = vc.map(|c| DocumentVisibility {
        filter: compile_filter(&format!("{c} == 'public'")).unwrap(),
    });
    let grant = CollectionGrant {
        principal: "reader".into(),
        workspace: "work".into(),
        collection: String::new(),
        actions: vec![AccessAction::Search as i32],
        field_permissions: Some(FieldPermissions {
            grants,
            disclose_document_identity: false,
        }),
        document_visibility: vis,
    };
    let pol = AccessPolicy {
        format_version: 3,
        revision: 1,
        resources: vec![CollectionResource {
            workspace: "work".into(),
            collection: String::new(),
        }],
        grants: vec![grant],
    };
    let pcfg = PrincipalConfig {
        name: "reader".into(),
        token: TOKEN.into(),
        ..Default::default()
    };
    let principals = Principals::from_configs(&[pcfg])
        .unwrap()
        .with_authorizer(Arc::new(PolicyAuthority::new(pol).unwrap()));
    CollectionSet::single(coord).with_principals(Arc::new(principals))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_only_dense_pages_and_deepens_collapse_while_k_zero_resolves_max_k() {
    let c = build_cluster(0).await;
    let (rerank, vec_only) = (with_rerank(&c.coord, 6, "body"), dense_sel(&c.qvec, ""));
    let noop = q_err(&rerank, q_req(2, 6, vec_only.clone())).await;
    assert_eq!(noop.code(), Code::InvalidArgument);

    let oracle = q_ok(&rerank, q_req(6, 0, vec_only.clone())).await;
    assert_eq!(oracle.executed, "search");
    let (mut cursor, mut paged) = (String::new(), Vec::new());
    for _ in 0..3 {
        let mut r = q_req(2, 0, vec_only.clone());
        r.cursor = cursor;
        let resp = q_ok(&rerank, r).await;
        paged.extend(resp.hits.iter().map(|h| h.doc_id));
        cursor = resp.next_cursor;
    }
    let want: Vec<u64> = oracle.hits.iter().map(|h| h.doc_id).collect();
    assert_eq!(paged, want);

    let mut creq = q_req(3, 0, vec_only.clone());
    creq.collapse = parent_col();
    assert_eq!(q_ok(&rerank, creq).await.groups.len(), 3);
    let at_max = q_ok(&rerank.with_max_k(4), q_req(0, 0, vec_only)).await;
    assert!(at_max.hits.len() == 4 && at_max.next_cursor.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn filtered_single_lexical_highlight_and_first_page_collapse_refusal_wording() {
    let c = build_cluster(0).await;
    let zero_s = with_rerank(&c.coord, 0, "body");
    let active = with_rerank(&c.coord, 6, "body");
    let filtered_lex = and_filtered("year >= 2021", lexical_sel("zebra appellate"));
    for coord in [&c.coord, &zero_s, &active] {
        let mut r = q_req(6, 0, filtered_lex.clone());
        r.highlight = Some(HighlightSpec::default());
        let resp = q_ok(coord, r).await;
        assert!(!resp.hits.is_empty() && resp.hits.iter().all(|h| !h.snippets.is_empty()));
    }
    for (coord, txt) in [(&zero_s, QUERY_TEXT), (&active, "  \t ")] {
        let mut bad = q_req(4, 4, dense_sel(&c.qvec, txt));
        bad.highlight = Some(HighlightSpec::default());
        assert_eq!(q_err(coord, bad).await.code(), Code::InvalidArgument);
    }
    let mut short = q_req(3, 3, and_filtered("year < 2024", lexical_sel("zebra")));
    short.collapse = parent_col();
    let err = q_err(&active, short).await;
    assert!(err.code() == Code::FailedPrecondition && err.message().contains("selection_k = 3"));
    assert!(!err.message().contains("under the cursor"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stage2_rerank_enforces_field_grants_visibility_and_lost_shard_skip() {
    let c = build_cluster(0).await;
    let sum_c = with_rerank(&c.coord, 6, "summary");
    let treq = q_req(4, 4, dense_sel(&c.qvec, QUERY_TEXT));
    let u = &[FieldAction::Use][..];
    let ud = &[FieldAction::Use, FieldAction::Disclose][..];

    let vec_set = authed_set(sum_c.clone(), &[("vector", u)], None);
    let plain_vec = q_req(4, 0, dense_sel(&c.qvec, ""));
    assert!(auth_res(&vec_set, plain_vec).await.is_ok());
    for gs in [&[("vector", u)][..], &[("vector", u), ("body", u)][..]] {
        let s = authed_set(sum_c.clone(), gs, None);
        assert_eq!(auth_code(&s, treq.clone()).await, Code::PermissionDenied);
    }
    let all_set = authed_set(sum_c, &[("vector", ud), ("body", u), ("summary", u)], None);
    let ok = auth_res(&all_set, treq.clone()).await.unwrap();
    assert_eq!(ok.executed, "search:turbo_rerank");
    let mut exp = treq;
    exp.explain = true;
    assert_eq!(auth_code(&all_set, exp).await, Code::PermissionDenied);

    let body_c = with_rerank(&c.coord, 6, "body");
    let bad_v = authed_set(body_c.clone(), &[("body", u)], Some("missing"));
    let lex_z = q_req(4, 4, lexical_sel("zebra"));
    assert_eq!(auth_code(&bad_v, lex_z).await, Code::FailedPrecondition);
    let ok_v = authed_set(body_c, &[("body", u)], Some("audience"));
    let vresp = auth_res(&ok_v, q_req(6, 6, lexical_sel("zebra")))
        .await
        .unwrap();
    assert!(vresp.hits.len() == 3 && vresp.hits.iter().all(|h| h.doc_id % 2 == 1));

    let (addr0, srv0) = serve_node((*c.nodes[0]).clone()).await;
    let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = format!("http://{}", dead.local_addr().unwrap());
    drop(dead);
    let base_p = CoordinatorServiceImpl::new(vec![addr0, dead_addr])
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default());
    let mut preq = q_req(3, 3, lexical_sel("zebra appellate"));
    preq.allow_partial_results = Some(true);
    let p = q_ok(&with_rerank(&base_p, 6, "body"), preq).await;
    assert!(p.status == QueryStatus::Warn as i32 && p.executed == "bm25_search:turbo_rerank");
    srv0.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_rerank_consumers_refuse_mixed_stage1_and_stage2_score_pools() {
    let c = build_cluster(1).await;
    let short = with_rerank(&c.coord, 2, "body");
    let lq = LexicalQuery {
        text: "boiler".into(),
        ..Default::default()
    };
    let bsq = SearchQuery {
        id: "b".into(),
        query: Some(Sq::Lexical(lq)),
    };
    let boost = BoostQuery {
        query: Some(bsq),
        base_weight: 1.0,
        boost_weight: 0.5,
        ..Default::default()
    };
    let scorer = CompositeScorer {
        operation: CompositeScoreOperation::WeightedSum as i32,
        dimensions: vec![ScoreDimension {
            id: "base".into(),
            weight: Some(1.0),
            source: Some(ScoreSignal {
                source: Some(score_signal::Source::Base(true)),
            }),
            normalization: ScoreNormalization::MinMax as i32,
            ..Default::default()
        }],
    };
    let mut rb = q_req(4, 4, lexical_sel("zebra"));
    rb.boosts = vec![boost];
    let mut rs = q_req(4, 4, lexical_sel("zebra"));
    rs.scorer = Some(scorer.clone());
    let mut rc = q_req(4, 4, lexical_sel("zebra"));
    rc.collapse = parent_col();
    for mut req in [rb, rs, rc] {
        let err = q_err(&short, req.clone()).await;
        assert!(err.code() == Code::InvalidArgument && err.message().contains("shortlist_size"));
        (req.k, req.selection_k) = (2, 2);
        let _ = q_ok(&short, req).await;
    }
    let mut mixed = q_req(7, 7, dense_sel(&c.qvec, QUERY_TEXT));
    mixed.scorer = Some(scorer);
    let m_err = q_err(&with_rerank(&c.coord, 8, "body"), mixed).await;
    assert_eq!(m_err.code(), Code::FailedPrecondition);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_ties_keep_winner_snippets_and_indented_text_truncates() {
    let txt = "Maritime appellate jurisdiction.";
    let (addr, srv) = start_mock_analysis().await;
    let rcli = RemoteClient::new(
        RemoteEndpointConfig::new(addr).with_priority(RemotePriority::Interactive),
    );
    let mut rem = RerankSpec::new(RerankBackend::Remote {
        client: Box::new(rcli),
        rerank_model: "mock-rerank".into(),
        embed_model: String::new(),
        qa_model: String::new(),
        temperature: 1.0,
    });
    rem.highlight_top_k = 1;
    let mk_c = |doc_id: u64, prior_score: f64| RerankCandidate {
        doc_id,
        prior_score,
        text: txt.into(),
        sentence_spans: vec![(0, 32)],
        lineage_span_start: 0,
    };
    let out = rerank_and_highlight_shortlist(&rem, QUERY_TEXT, &[mk_c(20, 0.9), mk_c(10, 0.1)], 0)
        .await
        .unwrap();
    assert_eq!((out[0].doc_id, out[1].doc_id), (10, 20));
    assert_eq!((out[0].snippets.len(), out[1].snippets.len()), (1, 0));

    let c = build_cluster(0).await;
    rem.shortlist_size = 6;
    let mut hreq = q_req(6, 6, dense_sel(&c.qvec, QUERY_TEXT));
    hreq.highlight = Some(HighlightSpec {
        max_snippets: 1,
        max_chars: 32,
        ..Default::default()
    });
    let resp = q_ok(&c.coord.with_rerank_spec(rem), hreq).await;
    let snip = &resp.hits[0].snippets[0];
    assert!(resp.hits[0].doc_id == 1 && snip.text.len() <= 32 && !snip.text.starts_with(' '));
    assert_eq!(
        &DOCS[1][snip.start as usize..snip.end as usize],
        snip.text.as_str()
    );
    srv.abort();
}
