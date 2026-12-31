//! Document mode over the HNSW graph provider: BALANCED discovery walks
//! the graph, and every chunk of each document is still returned with the
//! score an exhaustive scan gives it.

use super::*;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::pb::{
    node_service_client::NodeServiceClient, AddVectorsRequest, DenseExecutionMode,
    DenseFilterStrategy, DenseQuery, FlushRequest,
};

const GRAPH_SHARDS: usize = 2;

async fn start_graph_fleet() -> (CoordinatorServiceImpl, Vec<f32>, Vec<ShardGuard>) {
    let corpus = unit_vectors(ROWS, DIM, 0x9A7F);
    let per_shard = ROWS / GRAPH_SHARDS;
    let (analysis, mock) = start_mock_analysis().await;
    let mut handles = vec![ShardGuard::from(mock)];
    let mut addrs = Vec::new();
    for shard in 0..GRAPH_SHARDS {
        let start = shard * per_shard;
        let (addr, handle) = common::start_node(
            pipestream_search::vector::VectorIndex::create(pipestream_search::hnsw::HNSW, DIM, 8)
                .unwrap(),
            NodeConfig {
                vector_embedding: pipestream_search::harness::test_embedding(DIM),
                slot_offset: start as u64,
                analysis_addr: Some(analysis.clone()),
                integer_fields: vec!["year".into()],
                ..Default::default()
            },
        )
        .await;
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        client
            .add_documents(tokio_stream::iter((start..start + per_shard).map(document)))
            .await
            .unwrap();
        pipestream_search::harness::add_vectors(
            &client,
            tokio_stream::iter([AddVectorsRequest::vectors_only(
                corpus[start * DIM..(start + per_shard) * DIM].to_vec(),
                DIM as u32,
                TEST_MODEL,
            )]),
        )
        .await
        .unwrap();
        client.flush(FlushRequest {}).await.unwrap();
        addrs.push(addr);
        handles.push(ShardGuard::from(handle));
    }
    let coordinator =
        CoordinatorServiceImpl::new(addrs).with_bm25(Some(analysis), Default::default());
    (coordinator, corpus[7 * DIM..8 * DIM].to_vec(), handles)
}

fn graph_leaf(vector: &[f32], mode: DenseExecutionMode) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "d".into(),
            query: Some(search_query::Query::Dense(DenseQuery {
                field: "vector".into(),
                embedding_model: TEST_MODEL.into(),
                vector: vector.to_vec(),
                execution_mode: mode as i32,
                filter_strategy: if mode == DenseExecutionMode::Balanced {
                    DenseFilterStrategy::Speed as i32
                } else {
                    DenseFilterStrategy::Default as i32
                },
                ..Default::default()
            })),
        })),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graph_walk_returns_whole_documents_scored_like_a_full_scan() {
    let (coordinator, qvec, _handles) = start_graph_fleet().await;
    let every = query(
        &coordinator,
        QueryRequest {
            k: ROWS as u32,
            selection: Some(graph_leaf(&qvec, DenseExecutionMode::Exhaustive)),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .hits;
    assert_eq!(every.len(), ROWS);
    let scores = scores_by_row(&every);
    let response = query(
        &coordinator,
        QueryRequest {
            k: 3,
            selection: Some(graph_leaf(&qvec, DenseExecutionMode::Balanced)),
            collapse: parent_collapse(),
            document: document_mode(16, DocumentChunkOrder::Score),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(response.groups.len(), 3);
    for (group, rep) in response.groups.iter().zip(&response.hits) {
        let key = group_key(group);
        let mut rows: Vec<usize> = group.hits.iter().map(|h| h.doc_id as usize).collect();
        rows.sort_unstable();
        let expected: Vec<usize> = (0..ROWS).filter(|&r| key_of(r) == key).collect();
        assert_eq!(rows, expected, "every chunk of document {key}");
        assert_eq!(group.document_chunks as usize, expected.len());
        for hit in &group.hits {
            assert_eq!(
                hit.score.to_bits(),
                scores[&hit.doc_id].to_bits(),
                "row {}",
                hit.doc_id
            );
        }
        let outranks = group.hits.iter().any(|h| {
            !h.in_pool && (h.score > rep.score || (h.score == rep.score && h.doc_id < rep.doc_id))
        });
        assert_eq!(group.pool_missed_best_chunk, Some(outranks));
        let best = group.hits.iter().map(|h| h.score).fold(f32::MIN, f32::max);
        assert_eq!(
            group.best_chunk_score.map(f32::to_bits),
            Some(best.to_bits())
        );
    }
}
