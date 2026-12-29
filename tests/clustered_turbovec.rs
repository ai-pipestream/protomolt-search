//! Exact conformance for the product's distributed TurboVec transports.

mod common;
#[path = "common/dir.rs"]
mod dir;
#[path = "clustered_turbovec/model_refusals.rs"]
mod model_refusals;
#[path = "clustered_turbovec/product_shards.rs"]
mod product_shards;
#[path = "clustered_turbovec/public_routes.rs"]
mod public_routes;

use pipestream_search::clustered_turbovec::{ClusteredLabelFilter, ClusteredTurboVecBackend};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, DocLineage, FacetValue, FusionMode, HybridLegOptions,
    HybridSearchRequest, SearchRequest,
};
use pipestream_search::vector::{
    EmbeddedTurbovecCalibration, VectorIndex, VectorSearchOptions, EMBEDDED_TURBOVEC,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Server;
use tonic::Request;
use turbovec_grpc::proto::LabelBitmap;
use turbovec_grpc::{
    CoordinatorService, Index, IndexStore, NodeTable, ShardConfig, TurboVecService,
};

use product_shards::{bitmap, product_coordinator, serve_product_filter_shard, PRODUCT_CUTS};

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

/// One corpus, held by an embedded index and by a TurboVec cluster that is
/// reached over both transports.
struct Transports {
    corpus: Vec<f32>,
    calibration: EmbeddedTurbovecCalibration,
    embedded: VectorIndex,
    in_process: ClusteredTurboVecBackend,
    external: ClusteredTurboVecBackend,
}

impl Transports {
    async fn start() -> Self {
        let corpus = harness::unit_vectors(ROWS, DIM, 0xC105_7EED);
        let sample = &corpus[..512 * DIM];
        let config = VectorIndex::fit_backend_config(EMBEDDED_TURBOVEC, DIM, BITS, sample).unwrap();
        let calibration = pipestream_search::vector::embedded_turbovec_calibration(&config)
            .unwrap()
            .unwrap();
        let mut embedded = VectorIndex::from_backend_config(DIM, &config).unwrap();
        embedded.add(&corpus, DIM).unwrap();
        embedded.prepare().unwrap();
        let mut shards = Vec::new();
        for pair in [0, 173, 491, ROWS].windows(2) {
            let (start, end) = (pair[0], pair[1]);
            let mut index = turbovec::TurboQuantIndex::from_parts(
                Some(DIM),
                BITS,
                0,
                Vec::new(),
                Vec::new(),
                calibration.shift.clone(),
                calibration.scale.clone(),
            )
            .unwrap();
            index.add_2d(&corpus[start * DIM..end * DIM], DIM).unwrap();
            index.prepare();
            let labels = (start as u64..end as u64).collect();
            let (address, index_id) = serve_node(index, labels).await;
            shards.push(ShardConfig::with_index(address, index_id));
        }
        let (in_process, external) = both_transports(NodeTable::new(shards)).await;
        Self {
            corpus,
            calibration,
            embedded,
            in_process,
            external,
        }
    }

    /// Both transports' rankings of `queries`, which have to be the same.
    async fn ranking(
        &self,
        queries: &[f32],
        filter: Option<ClusteredLabelFilter>,
    ) -> Vec<Vec<(u64, u32)>> {
        let mut rankings = Vec::new();
        for backend in [&self.in_process, &self.external] {
            let answer = backend
                .search(queries.to_vec(), K as u32, filter.clone(), None, false)
                .await
                .unwrap();
            rankings.push(clustered_ranking(answer));
        }
        let external = rankings.pop().unwrap();
        assert_eq!(rankings.pop().unwrap(), external);
        external
    }
}

async fn both_transports(table: NodeTable) -> (ClusteredTurboVecBackend, ClusteredTurboVecBackend) {
    let in_process = ClusteredTurboVecBackend::in_process(CoordinatorService::new(table.clone()));
    let address = serve_coordinator(CoordinatorService::new(table)).await;
    let external =
        ClusteredTurboVecBackend::external(&address, pipestream_search::MAX_MESSAGE_BYTES).unwrap();
    (in_process, external)
}

async fn transports_rank_like_the_embedded_index(transports: &Transports) {
    for backend in [&transports.in_process, &transports.external] {
        let health = backend.health().await.unwrap();
        assert!(health.servable, "{}", health.error);
        assert_eq!(health.rows, ROWS as u64);
    }
    let embedded = &transports.embedded;
    let queries = harness::unit_vectors(4, DIM, 0xC105_7E02);
    let expected = ranking(embedded, &queries, K, None);
    assert_eq!(transports.ranking(&queries, None).await, expected);

    let admitted = vec![3, 172, 173, 490, 491, 767];
    let mut mask = vec![false; ROWS];
    for &id in &admitted {
        mask[id as usize] = true;
    }
    let expected_filtered = ranking(embedded, &queries, K, Some(&mask));
    let labels = ClusteredLabelFilter::Labels(admitted);
    let filtered = transports.ranking(&queries, Some(labels)).await;
    assert_eq!(filtered, expected_filtered);

    // Product shards need not share boundaries with vector shards. Their
    // packed filter segments still identify the same stable product rows.
    let bitmaps = PRODUCT_CUTS
        .windows(2)
        .map(|pair| bitmap(pair[0], pair[1], |label| label.is_multiple_of(2)))
        .collect();
    let expected_bitmap = ranking(embedded, &queries, K, Some(&even_rows()));
    let bitmaps = ClusteredLabelFilter::Bitmaps(bitmaps);
    let filtered = transports.ranking(&queries, Some(bitmaps)).await;
    assert_eq!(filtered, expected_bitmap);

    let zero = vec![0.0; DIM];
    let ties = transports.ranking(&zero, None).await;
    assert_eq!(
        ties[0].iter().map(|hit| hit.0).collect::<Vec<_>>(),
        (0..K as u64).collect::<Vec<_>>()
    );
    let nothing = ClusteredLabelFilter::Labels(Vec::new());
    assert!(transports.ranking(&zero, Some(nothing)).await[0].is_empty());
}

/// The rows the product shards call "scotus".
fn even_rows() -> Vec<bool> {
    (0..ROWS).map(|row| row.is_multiple_of(2)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn embedded_in_process_and_external_transports_are_bit_exact() {
    let transports = Transports::start().await;
    transports_rank_like_the_embedded_index(&transports).await;
    let products = public_routes::Products::start(&transports).await;
    products.filtered_search_is_exact().await;
    products.fp32_rerank_and_quality_profile_agree().await;
    products.ties_and_empty_filters_agree().await;
    products.health_names_the_backend().await;
    products.collapse_and_every_fusion_agree().await;
    products.refusals_agree().await;
    products.a_dead_backend_fails_alike().await;
}
