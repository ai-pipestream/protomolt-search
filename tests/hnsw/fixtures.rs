//! Shared multi-shard HNSW and facet-filtered HNSW cluster fixtures.

use super::*;
use pipestream_search::harness::TEST_MODEL;

pub(crate) const DIM: usize = 32;
pub(crate) const N_DOCS: usize = 2200;
pub(crate) const SHARDS: usize = 2;
pub(crate) const GENERATION: u64 = 3;

pub(crate) struct Fixture {
    pub(crate) coordinator: CoordinatorServiceImpl,
    pub(crate) addrs: Vec<String>,
    pub(crate) corpus: Vec<f32>,
    pub(crate) query_vector: Vec<f32>,
    pub(crate) handles: Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        for handle in &self.handles {
            handle.abort();
        }
    }
}

pub(crate) fn graph_index() -> VectorIndex {
    VectorIndex::create(HNSW, DIM, 8).unwrap()
}

/// A graph index that links its rows one after another, so every run walks
/// the same graph.
pub(crate) fn fixed_graph_index() -> VectorIndex {
    fixed_order(HnswConfig::default())
}

/// A [`fixed_graph_index`] with so few links that a pruned walk misses rows:
/// a test can count on one being left for the work past a walk's end.
pub(crate) fn sparse_graph_index() -> VectorIndex {
    fixed_order(HnswConfig {
        m: 8,
        ef_construction: 40,
        ..HnswConfig::default()
    })
}

fn fixed_order(config: HnswConfig) -> VectorIndex {
    let config = HnswConfig {
        build_mode: BuildMode::FixedOrder,
        ..config
    };
    VectorIndex::from_backend_config(DIM, &config.backend_config().unwrap()).unwrap()
}

pub(crate) async fn start_fixture() -> Fixture {
    let corpus = unit_vectors(N_DOCS, DIM, 0x4A5E_0001);
    let per_shard = N_DOCS / SHARDS;
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for shard in 0..SHARDS {
        let (addr, handle) = start_node(
            graph_index(),
            NodeConfig {
                vector_embedding: pipestream_search::harness::test_embedding(DIM),
                slot_offset: (shard * per_shard) as u64,
                analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                ..Default::default()
            },
        )
        .await;
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let (tx, rx) = mpsc::channel(per_shard);
        for i in 0..per_shard {
            tx.send(AddDocumentsRequest {
                text: format!("document {} about the appeal", shard * per_shard + i),
                analysis: Some(body_spec()),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        drop(tx);
        client.add_documents(ReceiverStream::new(rx)).await.unwrap();
        let start = shard * per_shard;
        // Two batches: a bulk build, then tail insertion into the live graph.
        let split = start + per_shard / 2;
        let (vtx, vrx) = mpsc::channel(4);
        vtx.send(AddVectorsRequest::vectors_only(
            corpus[start * DIM..split * DIM].to_vec(),
            DIM as u32,
            TEST_MODEL,
        ))
        .await
        .unwrap();
        vtx.send(AddVectorsRequest::vectors_only(
            corpus[split * DIM..(start + per_shard) * DIM].to_vec(),
            DIM as u32,
            TEST_MODEL,
        ))
        .await
        .unwrap();
        drop(vtx);
        pipestream_search::harness::add_vectors(&client, ReceiverStream::new(vrx))
            .await
            .unwrap();
        // Flush builds the HNSW graph over all appended rows; the node reports
        // the provider and its config.
        client.flush(FlushRequest {}).await.unwrap();
        let backend = client
            .get_vector_backend(GetVectorBackendRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(backend.num_vectors, per_shard as u64);
        assert_eq!(backend.descriptor.unwrap().backend_kind, HNSW);
        assert_eq!(backend.config.unwrap().backend_kind, HNSW);
        addrs.push(addr);
        handles.push(handle);
    }
    let coordinator = CoordinatorServiceImpl::new(addrs.clone())
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(GENERATION)
        .with_vector_field("vector", TEST_MODEL);
    Fixture {
        coordinator,
        addrs,
        corpus,
        query_vector: unit_vectors(1, DIM, 0x4A5E_0002),
        handles,
    }
}

pub(crate) fn dense_request(vector: &[f32], k: u32, mode: DenseExecutionMode) -> QueryRequest {
    QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "vec".into(),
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
        }),
        ..Default::default()
    }
}

pub(crate) async fn query(
    coordinator: &CoordinatorServiceImpl,
    req: QueryRequest,
) -> Result<QueryResponse, tonic::Status> {
    coordinator
        .query(Request::new(req))
        .await
        .map(|r| r.into_inner())
}

/// The FP32 inner-product top `k` as `(doc id, score)`.
pub(crate) fn fp32_top(corpus: &[f32], query: &[f32], k: usize) -> Vec<(u64, f32)> {
    let mut all: Vec<(u64, f32)> = corpus
        .as_chunks::<DIM>()
        .0
        .iter()
        .enumerate()
        .map(|(id, row)| (id as u64, row.iter().zip(query).map(|(a, b)| a * b).sum()))
        .collect();
    all.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    all.truncate(k);
    all
}

pub(crate) const FILTERED_SHARD_DOCS: usize = 7800;

/// Global doc id -> court: every even id is "wide" (half of each shard, well
/// above both the enumerate threshold and visit budget at this beam), one odd
/// id in 300 is "narrow" (26 rows a shard), one odd id in 30 is "sparse" (260
/// rows a shard, bridge-heavy when walked), the rest are "rest".
pub(crate) fn court_of(id: usize) -> &'static str {
    if id.is_multiple_of(2) {
        "wide"
    } else if id % 300 == 1 {
        "narrow"
    } else if id % 30 == 3 {
        "sparse"
    } else {
        "rest"
    }
}

/// Two graph shards, each larger than one scan chunk, whose documents carry
/// a `court` facet.
pub(crate) async fn start_filtered_fixture() -> (Fixture, Vec<String>) {
    start_faceted_fixture(graph_index, None).await
}

/// How many values the `grp` facet of [`start_grouped_fixture`] has: about
/// three documents of the fleet to each.
pub(crate) const GROUPS: usize = 5000;

/// As [`start_filtered_fixture`], on a graph of few links, and each
/// document also carries one of [`GROUPS`] values of a `grp` facet: groups
/// of about three rows, of which a deeper walk finds some late.
pub(crate) async fn start_grouped_fixture() -> (Fixture, Vec<String>) {
    start_faceted_fixture(sparse_graph_index, Some(GROUPS)).await
}

async fn start_faceted_fixture(
    index: fn() -> VectorIndex,
    groups: Option<usize>,
) -> (Fixture, Vec<String>) {
    let facet = |field: &str, value: String| FacetValue {
        field: field.into(),
        value,
    };
    let mut facet_fields = vec!["court".to_string()];
    facet_fields.extend(groups.map(|_| "grp".to_string()));
    let total = FILTERED_SHARD_DOCS * SHARDS;
    let corpus = unit_vectors(total, DIM, 0x4A5E_0055);
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for shard in 0..SHARDS {
        let start = shard * FILTERED_SHARD_DOCS;
        let (addr, handle) = start_node(
            index(),
            NodeConfig {
                vector_embedding: pipestream_search::harness::test_embedding(DIM),
                slot_offset: start as u64,
                analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                facet_fields: facet_fields.clone(),
                ..Default::default()
            },
        )
        .await;
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let (tx, rx) = mpsc::channel(8);
        let feeder = tokio::spawn(async move {
            for id in start..start + FILTERED_SHARD_DOCS {
                let mut facets = vec![facet("court", court_of(id).into())];
                facets.extend(groups.map(|groups| facet("grp", format!("g{}", id % groups))));
                tx.send(AddDocumentsRequest {
                    text: format!("opinion {id}"),
                    analysis: Some(body_spec()),
                    facets,
                    ..Default::default()
                })
                .await
                .unwrap();
            }
        });
        client.add_documents(ReceiverStream::new(rx)).await.unwrap();
        feeder.await.unwrap();
        let (vtx, vrx) = mpsc::channel(1);
        vtx.send(AddVectorsRequest::vectors_only(
            corpus[start * DIM..(start + FILTERED_SHARD_DOCS) * DIM].to_vec(),
            DIM as u32,
            TEST_MODEL,
        ))
        .await
        .unwrap();
        drop(vtx);
        pipestream_search::harness::add_vectors(&client, ReceiverStream::new(vrx))
            .await
            .unwrap();
        client.flush(FlushRequest {}).await.unwrap();
        addrs.push(addr);
        handles.push(handle);
    }
    let fixture = Fixture {
        coordinator: CoordinatorServiceImpl::new(addrs.clone())
            .with_vector_field("vector", TEST_MODEL),
        addrs: addrs.clone(),
        corpus,
        query_vector: Vec::new(),
        handles,
    };
    (fixture, addrs)
}

pub(crate) fn filtered_dense_request(
    vector: &[f32],
    k: u32,
    court: &str,
    mode: DenseExecutionMode,
) -> QueryRequest {
    let dense = dense_request(vector, k, mode).selection.unwrap();
    QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
                operator: SelectionOperator::And as i32,
                clauses: vec![
                    dense,
                    SelectionQuery {
                        node: Some(selection_query::Node::Filter(FilterQuery {
                            id: "court".into(),
                            predicate: Some(filter_query::Predicate::Cel(format!(
                                r#"court == "{court}""#
                            ))),
                        })),
                    },
                ],
                scoring: None,
            })),
        }),
        ..Default::default()
    }
}
