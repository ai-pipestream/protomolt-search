//! `BooleanQuery` cursor caps, request-scoped `Principal.max_k` propagation,
//! aggregation/prefix bounds, and `document_visibility` summary scoping.

mod common;

use std::sync::Arc;

use common::{access_policy, dense_selection, fit_calibration, unit_vectors};
use pipestream_search::{
    analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND},
    authorization::PolicyAuthority,
    cel::compile_filter,
    collections::CollectionSet,
    coordinator::CoordinatorServiceImpl,
    harness::embedded_backend_request,
    link::NodeLink,
    node::{NodeConfig, NodeServiceImpl},
    pb::{query_stream_response::Payload as StreamPayload, search_service_server::SearchService},
    pb::{search_query, search_variant, selection_query, *},
    quality::DenseQualityProfile,
    security::{PrincipalConfig, Principals},
};
use tokio_stream::StreamExt;
use tonic::{Code, Request, Status};

const DIM: usize = 16;
const KEY: [u8; 32] = [0x49; 32];
const CAPPED: &str = "capped-principal-0123456789abcdef";
const ADMIN: &str = "admin-principal-0123456789abcdef0";
const PUBLIC: &str = "public-principal-0123456789abcdef";
const BADCOL: &str = "badcol-principal-0123456789abcdef";

fn authed<T>(msg: T, token: &str) -> Request<T> {
    let mut req = Request::new(msg);
    let val = format!("Bearer {token}").parse().unwrap();
    req.metadata_mut().insert("authorization", val);
    req
}

fn pcfg(name: &str, token: &str, max_k: u32, admin: bool) -> PrincipalConfig {
    PrincipalConfig {
        name: name.into(),
        token: token.into(),
        max_k,
        admin,
        ..Default::default()
    }
}

fn assert_quota(err: Status, max_k: u32) {
    assert_eq!(err.code(), Code::ResourceExhausted, "{}", err.message());
    let cap = format!("max_k={max_k}");
    assert!(err.message().contains("capped") && err.message().contains(&cap));
}

fn capped_set(coord: &CoordinatorServiceImpl, coord_max: u32, user_max: u32) -> CollectionSet {
    let cfgs = [
        pcfg("capped", CAPPED, user_max, false),
        pcfg("admin", ADMIN, 0, true),
    ];
    let acts = [AccessAction::Search, AccessAction::Admin];
    let pol = access_policy(&["capped", "admin"], &[""], &acts);
    let p = Principals::from_configs(&cfgs).unwrap();
    let auth = Arc::new(p.with_policy(pol).unwrap());
    let m = coord.clone().with_max_k(coord_max);
    CollectionSet::single(m.with_cursor_signing_key(KEY)).with_principals(auth)
}

async fn q_ok<S: SearchService>(s: &S, r: QueryRequest, tok: Option<&str>) -> QueryResponse {
    let req = match tok {
        Some(t) => authed(r, t),
        None => Request::new(r),
    };
    SearchService::query(s, req).await.unwrap().into_inner()
}

async fn q_err<S: SearchService>(s: &S, r: QueryRequest, tok: Option<&str>) -> Status {
    let req = match tok {
        Some(t) => authed(r, t),
        None => Request::new(r),
    };
    SearchService::query(s, req).await.unwrap_err()
}

fn make_doc(g: usize, yr_val: i64, aud: &str) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: format!("{}precedent {aud} {g}", "alpha ".repeat(8 - g)),
        analysis: Some(body_spec()),
        integers: vec![IntegerValue {
            field: "year".into(),
            value: yr_val,
        }],
        facets: vec![FacetValue {
            field: "audience".into(),
            value: aud.into(),
        }],
        ..Default::default()
    }
}

async fn build_cluster(col: &str, mixed: bool) -> (Vec<Arc<NodeServiceImpl>>, Vec<f32>) {
    let corpus = unit_vectors(8, DIM, 0x4920_0001);
    let cal2 = fit_calibration(DIM, 2, &corpus);
    let cal4 = fit_calibration(DIM, 4, &corpus);
    let years = [10i64, 10, 10, 10, 20, 30, 40, 50];
    let auds = [
        "public", "secret", "secret", "secret", "public", "public", "secret", "secret",
    ];
    let mut nodes = Vec::new();
    for s in 0..2usize {
        let cfg = NodeConfig {
            slot_offset: (s * 10) as u64,
            collection: col.into(),
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            integer_fields: vec!["year".into()],
            facet_fields: vec!["audience".into()],
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            ..Default::default()
        };
        let node = Arc::new(NodeServiceImpl::new(None, cfg));
        let mut link = NodeLink::local(Arc::clone(&node));
        let (b, cal) = [(4, &cal4), (2, &cal2)][usize::from(mixed && s == 1)];
        let req = embedded_backend_request(DIM, b, &cal.0, &cal.1);
        link.configure_vector_backend(req).await.unwrap();
        let docs = (0..4).map(move |i| make_doc(s * 4 + i, years[s * 4 + i], auds[s * 4 + i]));
        link.add_documents(tokio_stream::iter(docs)).await.unwrap();
        let vectors = corpus[s * 4 * DIM..(s + 1) * 4 * DIM].to_vec();
        let vreq = AddVectorsRequest {
            vectors,
            dim: DIM as u32,
            ..Default::default()
        };
        link.add_vectors(tokio_stream::iter([vreq])).await.unwrap();
        nodes.push(node);
    }
    (nodes, corpus[..DIM].to_vec())
}

async fn quota_coord() -> (CoordinatorServiceImpl, Vec<f32>) {
    let (nodes, qvec) = build_cluster("", false).await;
    let c = CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default())
        .with_cursor_signing_key(KEY);
    (c, qvec)
}

fn lex_leaf(id: &str, text: &str) -> SelectionQuery {
    let q = LexicalQuery {
        text: text.into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let s = SearchQuery {
        id: id.into(),
        query: Some(search_query::Query::Lexical(q)),
    };
    SelectionQuery {
        node: Some(selection_query::Node::Search(s)),
    }
}

fn q_req(k: u32, cursor: &str, sel: SelectionQuery) -> QueryRequest {
    QueryRequest {
        k,
        cursor: cursor.into(),
        selection: Some(sel),
        ..Default::default()
    }
}

fn boolean_query(k: u32, cursor: &str, scorer: Option<CompositeScorer>) -> QueryRequest {
    let b = BooleanQuery {
        must: vec![lex_leaf("m", "alpha")],
        ..Default::default()
    };
    let node = Some(selection_query::Node::Boolean(b));
    let mut r = q_req(k, cursor, SelectionQuery { node });
    r.scorer = scorer;
    r
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_pooled_boolean_cursor_enforces_coordinator_and_principal_max_k() {
    let (coord, _) = quota_coord().await;
    let set5 = capped_set(&coord, 100, 5);
    let empty = boolean_query(2, "", Some(CompositeScorer::default()));
    assert_eq!(q_ok(&set5, empty, Some(CAPPED)).await.hits.len(), 2);

    let p1 = q_ok(&set5, boolean_query(3, "", None), Some(CAPPED)).await;
    assert_eq!((p1.hits.len(), p1.next_cursor.is_empty()), (3, false));
    let q2 = boolean_query(3, &p1.next_cursor, None);
    assert_quota(q_err(&set5, q2.clone(), Some(CAPPED)).await, 5);

    let direct5 = coord.clone().with_max_k(5);
    let p1_d = q_ok(&direct5, boolean_query(3, "", None), None).await;
    let derr = q_err(&direct5, boolean_query(3, &p1_d.next_cursor, None), None).await;
    assert_eq!(derr.code(), Code::InvalidArgument, "{derr}");
    assert!(derr.message().contains("max_k=5"), "{derr}");

    let set6 = capped_set(&coord, 100, 6);
    assert_eq!(q_ok(&set6, q2, Some(CAPPED)).await.hits.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn principal_max_k_enforced_on_hybrid_default_rrf_and_resumed_leaf_cursors() {
    let (coord, qvec) = quota_coord().await;
    let set50 = capped_set(&coord, 1000, 50);
    let make_h = |legs| HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "alpha".into(),
        vector: qvec.clone(),
        k: 4,
        analysis: Some(body_spec()),
        legs,
        ..Default::default()
    };
    let cascade_ok = SearchService::hybrid_search(&set50, authed(make_h(None), CAPPED)).await;
    assert!(cascade_ok.is_ok());
    let rrf_500 = HybridLegOptions {
        fusion_mode: FusionMode::GlobalRank as i32,
        rrf_k: 500.0,
        ..Default::default()
    };
    let herr = SearchService::hybrid_search(&set50, authed(make_h(Some(rrf_500)), CAPPED)).await;
    assert_quota(herr.unwrap_err(), 50);
    let bm25_arm = Bm25SearchRequest {
        text: "alpha".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let mk_var = |l: &str, q| SearchVariant {
        label: l.into(),
        query: Some(q),
    };
    let variants = vec![
        mk_var("lex", search_variant::Query::Bm25(bm25_arm)),
        mk_var("hyb", search_variant::Query::Hybrid(make_h(Some(rrf_500)))),
    ];
    let vreq = VariantSearchRequest {
        k: 4,
        variants,
        ..Default::default()
    };
    let verr = SearchService::variant_search(&set50, authed(vreq, CAPPED)).await;
    assert_quota(verr.unwrap_err(), 50);
    let set5 = capped_set(&coord, 100, 5);
    let vec_sel = dense_selection("vec", qvec, DenseExecutionMode::Exhaustive as i32, 0);
    for sel in [lex_leaf("lex", "alpha"), vec_sel] {
        assert_resumed_leaf_refused(&set5, sel).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cascade_hybrid_ignores_inert_rrf_k_above_principal_max_k() {
    let (coord, qvec) = quota_coord().await;
    let set50 = capped_set(&coord, 1000, 50);
    let make_h = |legs| HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "alpha".into(),
        vector: qvec.clone(),
        k: 4,
        analysis: Some(body_spec()),
        legs,
        ..Default::default()
    };
    let explicit_cascade = HybridLegOptions {
        fusion_mode: FusionMode::Cascade as i32,
        rrf_k: 500.0,
        ..Default::default()
    };
    let r =
        SearchService::hybrid_search(&set50, authed(make_h(Some(explicit_cascade)), CAPPED)).await;
    assert!(
        r.is_ok(),
        "cascade fusion never reads rrf_k: {}",
        r.unwrap_err()
    );
    let rrf_500 = HybridLegOptions {
        fusion_mode: FusionMode::GlobalRank as i32,
        rrf_k: 500.0,
        ..Default::default()
    };
    let err = SearchService::hybrid_search(&set50, authed(make_h(Some(rrf_500)), CAPPED))
        .await
        .unwrap_err();
    assert_quota(err, 50);
}

async fn assert_resumed_leaf_refused(set: &CollectionSet, sel: SelectionQuery) {
    let p1 = q_ok(set, q_req(3, "", sel.clone()), Some(CAPPED)).await;
    let over = q_req(3, &p1.next_cursor, sel);
    assert_quota(q_err(set, over.clone(), Some(CAPPED)).await, 5);
    let sreq = QueryStreamRequest {
        query: Some(over),
        ..Default::default()
    };
    let s = SearchService::query_stream(set, authed(sreq, CAPPED)).await;
    let mut stream = s.unwrap().into_inner();
    let mut code = None;
    while let Some(Ok(msg)) = stream.next().await {
        if let Some(StreamPayload::Completion(done)) = msg.payload {
            code = Some(done.error_code);
        }
    }
    assert_eq!(code, Some(Code::ResourceExhausted as u32));
}

async fn build_quality_profile(coord: &CoordinatorServiceImpl, rows: u64) -> DenseQualityProfile {
    let id = coord.live_dense_identity().await.unwrap();
    let head = format!(
        "format_version = 2\nprofile_id = \"q\"\nembedding_model = \"{}\"\ncorpus_generation = {}\ncorpus_rows = {rows}\ndimensions = {}\nprovider_backend = {:?}\nscoring_fingerprint = {:?}\nmeasured_queries = 4\ndefault_target_recall_ppm = 990000\n",
        pipestream_search::harness::TEST_MODEL,
        id.corpus_generation,
        id.dimensions,
        id.provider_backend,
        id.scoring_fingerprint
    );
    let body = "[[measurements]]\nk=2\ncandidates=4\nqueries=4\nmean_recall_ppm=900000\nmin_recall_ppm=900000\np50_total_ms=1.0\np50_selection_ms=0.5\np50_rerank_ms=0.5\n[[measurements]]\nk=2\ncandidates=8\nqueries=4\nmean_recall_ppm=990000\nmin_recall_ppm=990000\np50_total_ms=1.0\np50_selection_ms=0.5\np50_rerank_ms=0.5\n[[points]]\nk=2\ntarget_recall_ppm=900000\ncandidates=4\n[[points]]\nk=2\ntarget_recall_ppm=990000\ncandidates=8\n";
    DenseQualityProfile::parse(&format!("{head}{body}")).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dense_quality_and_collapse_auto_deepening_respect_principal_max_k() {
    let (coord, qvec) = quota_coord().await;
    let prof = build_quality_profile(&coord, 8).await;
    let profiled = coord.clone().with_dense_quality_profile(prof);
    let set5 = capped_set(&profiled, 100, 5);
    let (bal, fp32) = (
        DenseExecutionMode::Balanced as i32,
        DensePrecisionRequest::Fp32 as i32,
    );
    let dq = |target: Option<u32>| {
        let mut sel = dense_selection("vec", qvec.clone(), bal, fp32);
        if let Some(selection_query::Node::Search(sq)) = &mut sel.node {
            if let Some(search_query::Query::Dense(d)) = &mut sq.query {
                d.quality = target.map(|t| DenseQualityPolicy {
                    target_recall_ppm: t,
                    ..Default::default()
                });
            }
        }
        q_req(2, "", sel)
    };
    let ok = q_ok(&set5, dq(Some(900_000)), Some(CAPPED)).await;
    assert_eq!(ok.dense_quality.unwrap().selection_k, 4);
    for t in [Some(990_000), None] {
        assert_quota(q_err(&set5, dq(t), Some(CAPPED)).await, 5);
    }
    let mut col_q = q_req(2, "", lex_leaf("lex", "alpha"));
    col_q.collapse = Some(CollapseSpec {
        column: "year".into(),
        inner_hits: 1,
        ..Default::default()
    });
    let set4 = capped_set(&profiled, 100, 4);
    let adm = q_ok(&set4, col_q.clone(), Some(ADMIN)).await;
    assert_eq!(adm.groups.len(), 2);
    // The capped principal's pool stops at its max_k=4 holding 1 group:
    // a second may lie past it, so the query refuses rather than serving
    // one group with an empty cursor.
    let refused = q_err(&set4, col_q.clone(), Some(CAPPED)).await;
    assert_quota(
        Status::new(refused.code(), refused.message().to_string()),
        4,
    );
    assert!(
        refused.message().contains("1 groups") && refused.message().contains("the 2 the page"),
        "{}",
        refused.message()
    );
    // The first page of one group fits; resuming its cursor needs a second
    // group the capped pool cannot reach, so the resumed page refuses too.
    let mut first = col_q.clone();
    first.k = 1;
    let page = q_ok(&set4, first.clone(), Some(CAPPED)).await;
    assert_eq!(page.groups.len(), 1);
    assert!(!page.next_cursor.is_empty());
    let mut resumed = first;
    resumed.cursor = page.next_cursor;
    assert_quota(q_err(&set4, resumed, Some(CAPPED)).await, 4);
    // The same stop at the coordinator's own max_k refuses as well, as an
    // INVALID_ARGUMENT naming --max-k.
    let coord4 = capped_set(&profiled, 4, 100);
    let at_coord = q_err(&coord4, col_q, Some(ADMIN)).await;
    assert_eq!(
        at_coord.code(),
        Code::InvalidArgument,
        "{}",
        at_coord.message()
    );
    assert!(
        at_coord.message().contains("--max-k"),
        "{}",
        at_coord.message()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregate_and_lexical_prefix_upper_bounds_refuse_oversized_requests() {
    let (coord, _) = quota_coord().await;
    let agg = |r| SearchService::aggregate(&coord, Request::new(r));
    let base = AggregateRequest {
        group_by: "audience".into(),
        max_groups: 100_000,
        aggregations: vec![Aggregation {
            name: "u".into(),
            op: AggregateOp::Cardinality as i32,
            expression: "audience".into(),
            max_distinct: 1_000_000,
        }],
        histograms: vec![HistogramSpec {
            name: "h".into(),
            expression: "double(year)".into(),
            interval: 10.0,
            max_buckets: 65_536,
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(agg(base.clone()).await.is_ok());
    let mut bad_g = base.clone();
    bad_g.max_groups = 100_001;
    let mut bad_c = base.clone();
    bad_c.aggregations[0].max_distinct = 1_000_001;
    let mut bad_h = base;
    bad_h.histograms[0].max_buckets = 65_537;
    for (bad, needle) in [
        (bad_g, "max_groups"),
        (bad_c, "max_distinct"),
        (bad_h, "max_buckets"),
    ] {
        let err = agg(bad).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert!(err.message().contains(needle), "{err}");
    }
    let pfx = |n| Bm25SearchRequest {
        k: 4,
        analysis: Some(body_spec()),
        prefixes: (0..n)
            .map(|i| TermPrefix {
                prefix: format!("p{i}"),
                max_expansions: 4,
            })
            .collect(),
        ..Default::default()
    };
    let ok32 = SearchService::bm25_search(&coord, Request::new(pfx(32))).await;
    assert!(ok32.is_ok());
    let bad = SearchService::bm25_search(&coord, Request::new(pfx(33))).await;
    assert_eq!(bad.unwrap_err().code(), Code::InvalidArgument);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn document_visibility_scopes_summaries_and_withholds_preview_unrouted() {
    let (nodes, _) = build_cluster("docs", true).await;
    let del = DeleteDocumentsRequest {
        doc_ids: vec![3],
        ..Default::default()
    };
    let mut s0 = NodeLink::local(Arc::clone(&nodes[0]));
    s0.delete_documents(del).await.unwrap();
    let coord = CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_replicas(vec![Some("in-process://shard-0".into()), None])
        .with_collection("docs")
        .with_topology_generation(4);
    let mut pol = access_policy(&["admin", "pub", "bad"], &["docs"], &[AccessAction::Search]);
    pol.grants[0].actions.push(AccessAction::Admin as i32);
    let vis = |cel| {
        let filter = compile_filter(cel).unwrap();
        Some(DocumentVisibility { filter })
    };
    pol.grants[1].document_visibility = vis("audience == 'public'");
    pol.grants[2].document_visibility = vis("missing_col == 'public'");
    let cfgs = [
        pcfg("admin", ADMIN, 0, true),
        pcfg("pub", PUBLIC, 0, false),
        pcfg("bad", BADCOL, 0, false),
    ];
    let auth = Arc::new(PolicyAuthority::new(pol).unwrap());
    let p = Principals::from_configs(&cfgs).unwrap();
    let set = CollectionSet::named(vec![("docs".into(), coord)], Some("docs".into())).unwrap();
    assert_visibility_summaries(&set.with_principals(Arc::new(p.with_authorizer(auth)))).await;
}

async fn assert_visibility_summaries(set: &CollectionSet) {
    let list = |t| SearchService::list_collections(set, authed(ListCollectionsRequest {}, t));
    let health = |t| SearchService::health_summary(set, authed(HealthSummaryRequest::default(), t));
    let prev = |doc_ids, t| {
        let req = PreviewDocumentsRequest {
            doc_ids,
            ..Default::default()
        };
        SearchService::preview_documents(set, authed(req, t))
    };

    let ac = &list(ADMIN).await.unwrap().into_inner().collections[0];
    assert_eq!((ac.name.as_str(), ac.shards, ac.live_docs), ("docs", 2, 7));
    let ah = health(ADMIN).await.unwrap().into_inner();
    assert_eq!((ah.shards.len(), ah.provider_mismatch), (3, true));
    assert_eq!(ah.shards[0].deleted_docs, 1);
    let ap = prev(vec![0, 999], ADMIN).await.unwrap().into_inner();
    assert_eq!(ap.unrouted, vec![999]);

    let pc = &list(PUBLIC).await.unwrap().into_inner().collections[0];
    assert_eq!((pc.name.as_str(), pc.shards, pc.live_docs), ("docs", 1, 3));
    let ph = health(PUBLIC).await.unwrap().into_inner();
    assert!(!ph.provider_mismatch && ph.shards.len() == 1);
    let ps = &ph.shards[0];
    assert_eq!((ps.shard, ps.replica, ps.reachable), (0, false, true));
    assert_eq!(ps.live_docs, 3);
    assert_eq!((ps.deleted_docs, ps.ingest_active), (0, false));
    let pp = prev(vec![0, 1, 3, 10, 12, 999], PUBLIC).await.unwrap();
    let pp = pp.into_inner();
    let ids: Vec<u64> = pp.documents.iter().map(|d| d.doc_id).collect();
    assert_eq!((ids, pp.unrouted.is_empty()), (vec![0, 10], true));
    let (l_bad, h_bad) = (
        list(BADCOL).await.unwrap_err(),
        health(BADCOL).await.unwrap_err(),
    );
    assert_eq!(l_bad.code(), Code::FailedPrecondition);
    assert_eq!(h_bad.code(), Code::FailedPrecondition);
}
