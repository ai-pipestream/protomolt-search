//! Stage-2 calibrated reranking and semantic highlighting over dense and
//! composite shortlists.

use super::*;
use pipestream_search::harness::TEST_MODEL;

/// What the dense request asks the reranker.
const RERANK_TEXT: &str = "constitutional appellate jurisdiction maritime appeals";
/// The composite's lexical leg. BM25 ranks the short boiler log first on
/// its six words; a reranker, which scores the share of these words one
/// sentence holds, ranks the appellate sentence first on its seven.
const HYBRID_TEXT: &str = "industrial boiler valve pressure inspection log \
    appellate court affirmed constitutional jurisdiction maritime appeals";

/// A dense leg for `vector` OR a lexical leg for [`HYBRID_TEXT`], fused by RRF.
fn hybrid(vector: &[f32]) -> QueryRequest {
    let leg = |id: &str, query| SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: id.into(),
            query: Some(query),
        })),
    };
    let dense = search_query::Query::Dense(DenseQuery {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: vector.to_vec(),
        execution_mode: DenseExecutionMode::Exhaustive as i32,
        ..Default::default()
    });
    let lexical = search_query::Query::Lexical(LexicalQuery {
        text: HYBRID_TEXT.into(),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    QueryRequest {
        k: 4,
        selection_k: 4,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
                operator: SelectionOperator::Or as i32,
                clauses: vec![leg("vec", dense), leg("lex", lexical)],
                scoring: Some(SelectionScoreStrategy {
                    strategy: Some(selection_score_strategy::Strategy::Rrf(RrfScore::default())),
                }),
            })),
        }),
        ..Default::default()
    }
}

/// Four vectors where doc 0 is the query's exact match and doc 1 is the
/// blend `0.82 * v0 + 0.18 * v1`, normalized: doc 1 enters the stage-1 top 4
/// behind doc 0, then wins the stage-2 rerank.
fn blended_corpus() -> Vec<f32> {
    let mut corpus_vecs = unit_vectors(4, DIM, 0x1050_CAFE);
    let mut blended = vec![0.0_f32; DIM];
    let mut sq = 0.0_f32;
    for d in 0..DIM {
        let v = 0.82 * corpus_vecs[d] + 0.18 * corpus_vecs[DIM + d];
        blended[d] = v;
        sq += v * v;
    }
    let inv = 1.0 / sq.sqrt();
    for (dst, v) in corpus_vecs[DIM..2 * DIM].iter_mut().zip(blended) {
        *dst = v * inv;
    }
    corpus_vecs
}

/// Start shard `shard` of the two with sentence offsets: calibrated, holding
/// documents `2 * shard` and the next, each with its lineage span, and their
/// vectors.
async fn start_shard(
    shard: usize,
    docs: &[(&str, u32)],
    corpus_vecs: &[f32],
    cal: (&[f32], &[f32]),
) -> Arc<NodeServiceImpl> {
    let node = Arc::new(NodeServiceImpl::new(
        None,
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: (shard * 2) as u64,
            analysis_addr: Some(TURBO_ANALYSIS_BACKEND.to_string()),
            sentence_fields: vec!["body".into()],
            ..Default::default()
        },
    ));
    let mut link = NodeLink::local(Arc::clone(&node));
    link.configure_vector_backend(pipestream_search::harness::embedded_backend_request(
        DIM, 4, cal.0, cal.1,
    ))
    .await
    .unwrap();

    let doc_reqs: Vec<AddDocumentsRequest> = (0..2usize)
        .map(|local| {
            let id = shard * 2 + local;
            let (text, span_start) = docs[id];
            AddDocumentsRequest {
                text: text.to_string(),
                analysis: Some(body_spec()),
                lineage: Some(DocLineage {
                    parent_id: 77,
                    group_id: 1,
                    span_start,
                    span_end: span_start + text.len() as u32,
                }),
                ..Default::default()
            }
        })
        .collect();
    link.add_documents(tokio_stream::iter(doc_reqs))
        .await
        .unwrap();

    let start = shard * 2 * DIM;
    pipestream_search::harness::add_vectors(
        &link,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            corpus_vecs[start..start + 2 * DIM].to_vec(),
            DIM as u32,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    node
}

/// The calibrated reranker and the remote `turbo-kserve` reranker at
/// `mock_addr`, each with its label.
fn backends(mock_addr: String) -> Vec<(&'static str, RerankBackend)> {
    let remote_client = RemoteClient::new(
        RemoteEndpointConfig::new(mock_addr).with_priority(RemotePriority::Interactive),
    );
    vec![
        (
            "deterministic",
            RerankBackend::DeterministicCalibrated {
                platt_slope: 2.2,
                platt_intercept: -0.4,
            },
        ),
        (
            "remote_kserve",
            RerankBackend::Remote {
                client: Box::new(remote_client),
                rerank_model: "bge-reranker-v2-m3".into(),
                embed_model: String::new(),
                qa_model: String::new(),
                temperature: 1.0,
            },
        ),
    ]
}

/// A pure dense query with rerank text: the reranker promotes doc 1 above
/// doc 0, every score is calibrated into [0, 1], and doc 1's top snippet is
/// in parent offsets (lineage start 1000) with its highlights inside it.
async fn check_dense_rerank(
    label: &str,
    rerank_coord: &CoordinatorServiceImpl,
    q_vec: &[f32],
    docs: &[(&str, u32)],
) {
    let dense_reranked = SearchService::query(
        rerank_coord,
        Request::new(QueryRequest {
            k: 4,
            selection_k: 4,
            highlight: Some(HighlightSpec::default()),
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Search(SearchQuery {
                    id: "vec".into(),
                    query: Some(search_query::Query::Dense(DenseQuery {
                        field: "vector".into(),
                        embedding_model: TEST_MODEL.into(),
                        vector: q_vec.to_vec(),
                        execution_mode: DenseExecutionMode::Exhaustive as i32,
                        query_text: RERANK_TEXT.into(),
                        ..Default::default()
                    })),
                })),
            }),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();

    assert!(
        dense_reranked.executed.contains("turbo_rerank"),
        "{label}: executed={}",
        dense_reranked.executed
    );
    assert_eq!(
        dense_reranked.hits[0].doc_id, 1,
        "{label}: expected Doc 1 promoted above Doc 0"
    );
    for hit in &dense_reranked.hits {
        assert!(
            (0.0..=1.0).contains(&hit.score),
            "{label}: uncalibrated score {}",
            hit.score
        );
    }
    let top_snips = &dense_reranked.hits[0].snippets;
    assert!(
        !top_snips.is_empty(),
        "{label}: pure dense hit must carry semantic snippets"
    );
    let snip = &top_snips[0];
    assert!(
        snip.start >= 1000 && snip.end > snip.start,
        "{label}: expected parent lineage offset >= 1000, got {}..{}",
        snip.start,
        snip.end
    );
    let local_start = (snip.start - 1000) as usize;
    let local_end = (snip.end - 1000) as usize;
    assert_eq!(&docs[1].0[local_start..local_end], snip.text.as_str());
    assert!(snip.text.contains("jurisdiction") || snip.text.contains("appellate"));
    assert!(!snip.highlights.is_empty());
    assert!(snip.highlights[0].start >= snip.start && snip.highlights[0].end <= snip.end);
}

/// Without a reranker, doc 0 leads both the pure dense query (with no
/// snippets) and the composite.
async fn check_stage1_puts_doc_0_first(base_coord: &CoordinatorServiceImpl, q_vec: &[f32]) {
    // Baseline WITHOUT Stage-2 rerank: Doc 0 wins pure dense search (exact vector match) and has empty snippets!
    let baseline = SearchService::query(
        base_coord,
        Request::new(QueryRequest {
            k: 4,
            selection: Some(common::dense_selection(
                "vec",
                q_vec.to_vec(),
                DenseExecutionMode::Exhaustive as i32,
                0,
            )),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(baseline.hits[0].doc_id, 0);
    assert!(baseline.hits[0].snippets.is_empty());

    // The composite's Stage-1 order, which a reranker has to overturn.
    let stage1 = SearchService::query(base_coord, Request::new(hybrid(q_vec)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stage1.hits[0].doc_id, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stage2_rerank_and_highlight_reorders_dense_and_composite_and_composes_lineage_offsets() {
    let (mock_addr, mock_handle) = start_mock_analysis().await;

    // Build 4 vectors where Doc 0 has the closest vector to our query (`corpus_vecs[0]`),
    // while Doc 1 has a blended vector (`0.82 * v0 + 0.18 * v1`, normalized) so Doc 1 enters
    // the Stage-1 top-4 shortlist behind Doc 0, then wins Stage-2 cross-encoder reranking!
    let corpus_vecs = blended_corpus();
    let (shift, scale) = fit_calibration(DIM, 4, &corpus_vecs);

    // Doc 1 carries `DocLineage { span_start: 1000 }` and two sentences; sentence 2 has exact
    // semantic overlap with `"constitutional appellate jurisdiction maritime appeals"`.
    let docs = [
        ("Industrial boiler valve pressure inspection log.", 0u32),
        (
            "Introductory docket header. The appellate court affirmed constitutional jurisdiction over maritime appeals.",
            1000u32,
        ),
        ("Municipal street lighting maintenance schedule.", 0u32),
        ("Agricultural grain elevator storage inventory.", 0u32),
    ];

    let mut nodes = Vec::new();
    for shard in 0..2usize {
        let node = start_shard(shard, &docs, &corpus_vecs, (&shift, &scale)).await;
        nodes.push(node);
    }

    let base_coord = CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.to_string()), Default::default());
    let q_vec = corpus_vecs[..DIM].to_vec();

    check_stage1_puts_doc_0_first(&base_coord, &q_vec).await;

    // Test BOTH `DeterministicCalibrated` AND `Remote` (`turbo-kserve` HTTP/2 `RerankAndHighlight`)!
    let backends = backends(mock_addr);

    for (label, backend) in backends {
        let mut spec = RerankSpec::new(backend);
        spec.shortlist_size = 4;
        spec.highlight_top_k = 4;
        spec.max_snippets_per_candidate = 2;
        spec.compose_parent_lineage_offsets = true;

        let rerank_coord = base_coord.clone().with_rerank_spec(spec);

        // 1. Pure `DenseQuery` (zero lexical postings matched!):
        //    - Doc 1 is promoted to Rank 0 above Doc 0!
        //    - Calibrated scores lie strictly in `[0.0, 1.0]`.
        //    - `QueryHit.snippets` is populated on pure dense hits with `DocLineage.span_start` (`1000`) composed!
        check_dense_rerank(label, &rerank_coord, &q_vec, &docs).await;

        // 2. Hybrid `CompositeSearchStrategy` (`RrfScore` + `SelectionOperator::Or`):
        //    the reranker moves Doc 1 above the Doc 0 that Stage 1 put first.
        let hybrid_reranked = SearchService::query(
            &rerank_coord,
            Request::new(QueryRequest {
                highlight: Some(HighlightSpec::default()),
                ..hybrid(&q_vec)
            }),
        )
        .await
        .unwrap()
        .into_inner();

        assert!(hybrid_reranked.executed.contains("turbo_rerank"));
        assert_eq!(hybrid_reranked.hits[0].doc_id, 1);
        assert!(!hybrid_reranked.hits[0].snippets.is_empty());
    }

    mock_handle.abort();
}
