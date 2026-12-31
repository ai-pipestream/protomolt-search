//! What a restricted reader learns of an answer a shard is missing from.

use super::*;
use common::{unit_vectors, BIT_WIDTH, DIM};
use pipestream_search::harness::staged_scan::{staged_scan_index, ScanStage};
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::vector::{VectorIndex, EMBEDDED_TURBOVEC};

const SHARD_ROWS: usize = 4;

/// Two in-process shards of public documents with one vector each, and the
/// query vector. Shard 1 scans under `stage`.
async fn vector_fleet(stage: &Arc<ScanStage>) -> (CoordinatorServiceImpl, Vec<f32>) {
    let corpus = unit_vectors(2 * SHARD_ROWS, DIM, 0x0249_0001);
    let mut nodes = Vec::new();
    for shard in 0..2 {
        // Documents go in before vectors, so ids and vector slots align.
        let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, BIT_WIDTH).unwrap();
        if shard == 1 {
            index = staged_scan_index(index, Arc::clone(stage));
        }
        let config = NodeConfig {
            slot_offset: (shard * SHARD_ROWS) as u64,
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            facet_fields: vec!["audience".into()],
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            ..Default::default()
        };
        let node = Arc::new(NodeServiceImpl::new(Some(index), config));
        let documents = (0..SHARD_ROWS).map(|_| AddDocumentsRequest {
            text: "alpha".into(),
            analysis: Some(body_spec()),
            facets: vec![FacetValue {
                field: "audience".into(),
                value: "public".into(),
            }],
            ..Default::default()
        });
        let mut link = NodeLink::local(node.clone());
        link.add_documents(tokio_stream::iter(documents))
            .await
            .unwrap();
        let rows = &corpus[shard * SHARD_ROWS * DIM..(shard + 1) * SHARD_ROWS * DIM];
        pipestream_search::harness::add_vectors(
            &link,
            tokio_stream::iter([AddVectorsRequest::vectors_only(
                rows.to_vec(),
                DIM as u32,
                TEST_MODEL,
            )]),
        )
        .await
        .unwrap();
        nodes.push(node);
    }
    let coordinator = CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default())
        .with_stream_search(true)
        .with_allow_partial_results(true);
    (coordinator, corpus[..DIM].to_vec())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restricted_reader_of_a_partial_answer_reads_its_status_counts_and_reasons_only() {
    let stage = Arc::new(ScanStage::default());
    let (owner, vector) = vector_fleet(&stage).await;
    let exhaustive = DenseExecutionMode::Exhaustive as i32;
    let ask = QueryRequest {
        // More rows than shard 0 holds, so no floor reaches shard 1.
        k: (2 * SHARD_ROWS) as u32,
        selection: Some(common::dense_selection("vec", vector, exhaustive, 0)),
        include_shard_stats: true,
        shard_timeout_ms: Some(300),
        ..Default::default()
    };
    let reader = service(
        owner.clone(),
        Arc::new(PolicyAuthority::new(policy(None, true)).unwrap()),
    );
    let whole = SearchService::query(&reader, request(ask.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    assert_eq!(whole.hits.len(), 2 * SHARD_ROWS);

    // Shard 1 now holds its scan until a floor arrives, and none does.
    stage.hold_for_floor(true);
    let open = SearchService::query(&owner, Request::new(ask.clone())).await;
    let restricted = SearchService::query(&reader, request(ask)).await;
    stage.hold_for_floor(false);
    let (open, restricted) = (open.unwrap().into_inner(), restricted.unwrap().into_inner());

    let timed_out = Some(QueryCoverage {
        shards_planned: 2,
        shards_complete: 1,
        shards_missing: 1,
        timed_out: true,
        ..Default::default()
    });
    assert_eq!(open.status, QueryStatus::Warn as i32);
    assert_eq!(open.coverage, timed_out);
    assert_eq!(open.issues.len(), 1, "{:?}", open.issues);
    let told = &open.issues[0];
    assert!(
        !told.target.is_empty() && !told.detail.is_empty(),
        "{told:?}"
    );
    assert!(!open.shard_stats.is_empty());
    assert!(!open.execution_details_redacted);

    assert_eq!(restricted.status, QueryStatus::Warn as i32);
    assert_eq!(restricted.hits.len(), SHARD_ROWS, "the rows of shard 0");
    assert_eq!(restricted.coverage, timed_out);
    assert_eq!(
        restricted.issues,
        vec![QueryIssue {
            reason: QueryIssueReason::ShardTimeout as i32,
            stage: told.stage,
            shard: Some(1),
            ..Default::default()
        }]
    );
    assert!(restricted.shard_stats.is_empty(), "although asked for");
    assert!(restricted.execution_details_redacted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restricted_readers_boost_scores_the_rows_of_the_shards_its_query_still_has() {
    let stage = Arc::new(ScanStage::default());
    let (owner, vector) = vector_fleet(&stage).await;
    let exhaustive = DenseExecutionMode::Exhaustive as i32;
    let dense = search_query::Query::Dense(DenseQuery {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: vector.clone(),
        ..Default::default()
    });
    let lexical = search_query::Query::Lexical(LexicalQuery {
        text: "alpha".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    let reader = service(
        owner,
        Arc::new(PolicyAuthority::new(policy(None, true)).unwrap()),
    );
    let by_the_boost = |answer: &QueryResponse| {
        let scored = |hit: &&QueryHit| hit.matched.iter().any(|id| id == "boost");
        answer.hits.iter().filter(scored).count()
    };
    for (name, boost) in [("dense", dense), ("lexical", lexical)] {
        let boost = SearchQuery {
            id: "boost".into(),
            query: Some(boost),
        };
        let ask = QueryRequest {
            k: (2 * SHARD_ROWS) as u32,
            selection: Some(common::dense_selection(
                "vec",
                vector.clone(),
                exhaustive,
                0,
            )),
            boosts: vec![BoostQuery {
                query: Some(boost),
                ..Default::default()
            }],
            shard_timeout_ms: Some(300),
            ..Default::default()
        };
        let whole = SearchService::query(&reader, request(ask.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{name}");
        assert_eq!(by_the_boost(&whole), 2 * SHARD_ROWS, "{name}");

        // Shard 1 times out before it sends a row, so the answer the boost
        // scores under the reader's document view holds none of its rows.
        stage.hold_for_floor(true);
        let partial = SearchService::query(&reader, request(ask)).await;
        stage.hold_for_floor(false);
        let partial = partial.unwrap().into_inner();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{name}");
        assert_eq!(partial.hits.len(), SHARD_ROWS, "{name}: shard 0's rows");
        assert_eq!(by_the_boost(&partial), SHARD_ROWS, "{name}");
    }
}
