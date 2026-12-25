//! Exact conformance for the product's distributed TurboVec transports.

mod common;
#[path = "clustered_turbovec/embedded_in_process_and_external_transports_are_bit_exact.rs"]
mod embedded_in_process_and_external_transports_are_bit_exact;
#[path = "clustered_turbovec/model_refusals.rs"]
mod model_refusals;

use pipestream_search::clustered_turbovec::{ClusteredLabelFilter, ClusteredTurboVecBackend};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddDocumentsRequest, AddVectorsRequest, ClusterHealthRequest,
    DenseQualityPolicy, DenseQuery, DocLineage, FacetValue, FusionMode, HybridLegOptions,
    HybridSearchRequest, QueryRequest, SearchQuery, SearchRequest, SelectionQuery,
};
use pipestream_search::vector::{VectorIndex, VectorSearchOptions, EMBEDDED_TURBOVEC};
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Server;
use tonic::Request;
use turbovec_grpc::proto::LabelBitmap;
use turbovec_grpc::{
    CoordinatorService, Index, IndexStore, NodeTable, ShardConfig, TurboVecService,
};

const DIM: usize = 64;
const BITS: usize = 4;
const ROWS: usize = 768;
const K: usize = 17;

async fn serve_node(index: turbovec::TurboQuantIndex, labels: Vec<u64>) -> (String, String) {
    let store = IndexStore::new();
    let index_id = store.insert_labelled(Index::Positional(index), labels);
    let service = TurboVecService::new(store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        Server::builder()
            .add_service(service.into_query_server())
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    (address, index_id)
}

async fn serve_coordinator(service: CoordinatorService) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        Server::builder()
            .add_service(service.into_server())
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    address
}

async fn serve_product_filter_shard(
    analysis: &str,
    start: usize,
    end: usize,
    vectors: Vec<f32>,
    shift: &[f32],
    scale: &[f32],
) -> (
    String,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let (address, handle) = common::start_empty_node(NodeConfig {
        slot_offset: start as u64,
        analysis_addr: Some(analysis.to_string()),
        facet_fields: vec!["court".to_string()],
        ..pipestream_search::harness::stated_embedding(pipestream_search::harness::TEST_MODEL, DIM)
    })
    .await;
    let mut client = NodeServiceClient::connect(address.clone()).await.unwrap();
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, BITS, shift, scale,
        ))
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        for id in start..end {
            tx.send(AddDocumentsRequest {
                text: format!("opinion {id}"),
                facets: vec![FacetValue {
                    field: "court".to_string(),
                    value: if id.is_multiple_of(2) {
                        "scotus".to_string()
                    } else {
                        "ca5".to_string()
                    },
                }],
                lineage: Some(DocLineage {
                    parent_id: (id / 3) as u64,
                    group_id: (id / 9) as u64,
                    span_start: 0,
                    span_end: 10,
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        }
    });
    client.add_documents(ReceiverStream::new(rx)).await.unwrap();
    client
        .add_vectors(tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            vectors,
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        )]))
        .await
        .unwrap();
    (address, handle)
}

fn bitmap(start: usize, end: usize, admitted: impl Fn(usize) -> bool) -> LabelBitmap {
    let label_count = end - start;
    let mut bits = vec![0; label_count.div_ceil(8)];
    for label in start..end {
        if admitted(label) {
            let local = label - start;
            bits[local / 8] |= 1 << (local % 8);
        }
    }
    LabelBitmap {
        base_label: start as u64,
        label_count: label_count as u64,
        bits,
    }
}

fn ranking(
    index: &VectorIndex,
    queries: &[f32],
    k: usize,
    allow: Option<&[bool]>,
) -> Vec<Vec<(u64, u32)>> {
    let mut options = VectorSearchOptions::new();
    if let Some(allow) = allow {
        options = options.with_allowlist(allow);
    }
    let result = index.search(queries, k, options);
    (0..result.query_count)
        .map(|query| {
            let mut hits: Vec<(u64, u32)> = result
                .slots_for_query(query)
                .iter()
                .zip(result.scores_for_query(query))
                .filter_map(|(&slot, &score)| (slot >= 0).then_some((slot as u64, score.to_bits())))
                .collect();
            hits.sort_by(|a, b| {
                f32::from_bits(b.1)
                    .total_cmp(&f32::from_bits(a.1))
                    .then_with(|| a.0.cmp(&b.0))
            });
            hits
        })
        .collect()
}

fn clustered_ranking(
    response: turbovec_grpc::proto::CollectionSearchResponse,
) -> Vec<Vec<(u64, u32)>> {
    response
        .results
        .into_iter()
        .map(|result| {
            result
                .neighbours
                .into_iter()
                .map(|hit| {
                    (
                        hit.label
                            .expect("product collections require stable labels"),
                        hit.score.to_bits(),
                    )
                })
                .collect()
        })
        .collect()
}
