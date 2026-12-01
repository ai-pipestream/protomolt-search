//! Exact bit-plane conformance across embedded TurboVec, single-node `turbovec-grpc`,
//! and sharded `ClusteredTurboVecBackend` transports.
//!
//! Every index holds at least 32,768 rows, the size at which TurboVec moves a host
//! that has the plane kernels to its bit-plane layout. The test fails on a host that
//! stays in the sequential layout, so a pass always covers plane streaming on the
//! coordinator and exhaustive chunked search on the embedded and single-node surfaces.

use std::collections::BTreeSet;

use pipestream_search::clustered_turbovec::{ClusteredLabelFilter, ClusteredTurboVecBackend};
use pipestream_search::harness;
use pipestream_search::vector::{
    embedded_turbovec_calibration, VectorIndex, VectorSearchOptions, EMBEDDED_TURBOVEC,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use turbovec_grpc::proto::turbo_vec_query_client::TurboVecQueryClient;
use turbovec_grpc::proto::{CollectionSearchResponse, LabelBitmap, SearchRequest};
use turbovec_grpc::{
    CoordinatorService, Index, IndexStore, NodeTable, ShardConfig, TurboVecService,
};

#[path = "common/dir.rs"]
mod dir;
use dir::tempdir;

const DIM: usize = 64;
const K: usize = 100;
const QUERY_COUNT: usize = 3;
const CALIBRATION_SAMPLE_ROWS: usize = 512;
const SHARD_ZERO_ROWS: usize = 32_800;
const TOTAL_ROWS: usize = 65_605;
/// Each query is copied into three rows, two in shard zero and one past the shard cut,
/// so its best hits tie inside one shard and across the merge. Multiples of this
/// stride pass the label list and the bitmaps alike.
const TIED_ROW_STRIDE: usize = 819;
const TIED_ROW_STEPS: [usize; 3] = [5, 20, 45];

/// A TurboVec image opens with this magic and container version. The bit width and
/// index kind follow, then the unit layout its searches use.
const IMAGE_PREFIX: &[u8] = b"TV8\0\x01";
const IMAGE_LAYOUT_OFFSET: usize = 7;
const LAYOUT_BIT_PLANES: u8 = 1;

/// Per query, the hits in the order the surface returned them: stable id and score bits.
type Ranking = Vec<Vec<(u64, u32)>>;

/// One admission predicate in the two forms the surfaces take.
struct FilterCase {
    name: &'static str,
    mask: Option<Vec<bool>>,
    clustered: Option<ClusteredLabelFilter>,
}

struct PlanesCluster {
    bit_width: usize,
    embedded: VectorIndex,
    shard_zero_embedded: VectorIndex,
    shard_zero_address: String,
    shard_zero_id: String,
    in_process: ClusteredTurboVecBackend,
    external: ClusteredTurboVecBackend,
}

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

fn embedded_ranking(index: &VectorIndex, queries: &[f32], allow: Option<&[bool]>) -> Ranking {
    let mut options = VectorSearchOptions::new();
    if let Some(allow) = allow {
        options = options.with_allowlist(allow);
    }
    let result = index.search(queries, K, options);
    (0..result.query_count)
        .map(|query| {
            result
                .slots_for_query(query)
                .iter()
                .zip(result.scores_for_query(query))
                .filter_map(|(&slot, &score)| (slot >= 0).then_some((slot as u64, score.to_bits())))
                .collect()
        })
        .collect()
}

fn clustered_ranking(response: CollectionSearchResponse) -> Ranking {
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

async fn node_unary_ranking(
    cluster: &PlanesCluster,
    queries: &[f32],
    allowlist: Vec<u64>,
) -> Ranking {
    let mut client = TurboVecQueryClient::connect(cluster.shard_zero_address.clone())
        .await
        .unwrap();
    let response = client
        .search(SearchRequest {
            index_id: cluster.shard_zero_id.clone(),
            queries: queries.to_vec(),
            k: K as u32,
            allowlist,
        })
        .await
        .unwrap()
        .into_inner();
    response
        .results
        .into_iter()
        .map(|row| {
            row.ids
                .into_iter()
                .zip(row.scores)
                .map(|(slot, score)| (slot, score.to_bits()))
                .collect()
        })
        .collect()
}

/// TurboVec exposes its layout only through the image it writes, whose header records
/// the layout a load of that image would build. For an index filled once and prepared,
/// as every index here is, that is the layout its searches run on. A host without the
/// plane kernels keeps the sequential layout at any size, and every comparison in this
/// file would still agree without running a plane path.
fn assert_bit_plane_layout(image: &[u8], what: &str) {
    assert_eq!(
        &image[..IMAGE_PREFIX.len()],
        IMAGE_PREFIX,
        "{what}: unknown TurboVec image header, so its layout byte cannot be read"
    );
    assert_eq!(
        image[IMAGE_LAYOUT_OFFSET], LAYOUT_BIT_PLANES,
        "{what}: this host keeps the sequential layout, so no bit-plane path would run; \
         the layout needs AVX-512 F, BW, VBMI and VNNI on x86_64, or aarch64 with \
         dotprod at 4 bits, and no TURBOVEC switch turning it off"
    );
}

fn embedded_image(index: &VectorIndex, tag: &str) -> Vec<u8> {
    let dir = tempdir(tag);
    let path = dir.join("index.tv");
    index.write(&path).unwrap();
    std::fs::read(&path).unwrap()
}

/// The rows that hold a copy of query `query`, in ascending order.
fn tied_rows(query: usize) -> impl Iterator<Item = usize> {
    TIED_ROW_STEPS
        .into_iter()
        .map(move |step| TIED_ROW_STRIDE * (step + query))
}

/// Properties that hold whatever TurboVec scores: a full page, only admitted ids below
/// `rows`, no id twice, best score first with ties in ascending id order, and the
/// copies of the query leading with one score.
fn assert_well_formed(ranking: &Ranking, rows: usize, mask: Option<&[bool]>, what: &str) {
    assert_eq!(ranking.len(), QUERY_COUNT, "{what}: one ranking per query");
    for (query, hits) in ranking.iter().enumerate() {
        assert_eq!(hits.len(), K, "{what}: hit count");
        assert!(
            hits.iter().all(|&(id, _)| {
                (id as usize) < rows && mask.is_none_or(|mask| mask[id as usize])
            }),
            "{what}: a hit is outside the admitted ids"
        );
        let ids: BTreeSet<u64> = hits.iter().map(|&(id, _)| id).collect();
        assert_eq!(ids.len(), K, "{what}: an id is returned twice");
        assert!(
            hits.windows(2).all(|pair| {
                let (upper, lower) = (f32::from_bits(pair[0].1), f32::from_bits(pair[1].1));
                upper > lower || (upper == lower && pair[0].0 < pair[1].0)
            }),
            "{what}: hits are not best first with ties by ascending id"
        );
        let copies: Vec<u64> = tied_rows(query)
            .filter(|&row| row < rows)
            .map(|row| row as u64)
            .collect();
        let lead = &hits[..copies.len()];
        assert!(
            lead.iter().map(|hit| hit.0).eq(copies) && lead.iter().all(|hit| hit.1 == lead[0].1),
            "{what}: the copies of the query do not lead the ranking with one score"
        );
    }
}

fn build_bitmap(start: usize, end: usize, admitted: impl Fn(usize) -> bool) -> LabelBitmap {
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

async fn build_planes_cluster(corpus: &[f32], bit_width: usize) -> PlanesCluster {
    let config = VectorIndex::fit_backend_config(
        EMBEDDED_TURBOVEC,
        DIM,
        bit_width,
        &corpus[..CALIBRATION_SAMPLE_ROWS * DIM],
    )
    .unwrap();
    let calibration = embedded_turbovec_calibration(&config).unwrap().unwrap();

    let mut embedded = VectorIndex::from_backend_config(DIM, &config).unwrap();
    embedded.add(corpus, DIM).unwrap();
    embedded.prepare().unwrap();
    assert_bit_plane_layout(
        &embedded_image(&embedded, "all"),
        &format!("bit_width {bit_width} embedded index"),
    );

    let mut shard_zero_embedded = VectorIndex::from_backend_config(DIM, &config).unwrap();
    shard_zero_embedded
        .add(&corpus[..SHARD_ZERO_ROWS * DIM], DIM)
        .unwrap();
    shard_zero_embedded.prepare().unwrap();
    assert_bit_plane_layout(
        &embedded_image(&shard_zero_embedded, "shard-zero"),
        &format!("bit_width {bit_width} embedded shard zero"),
    );

    let mut shards = Vec::new();
    for (start, end) in [(0, SHARD_ZERO_ROWS), (SHARD_ZERO_ROWS, TOTAL_ROWS)] {
        let mut index = turbovec::TurboQuantIndex::from_parts(
            Some(DIM),
            bit_width,
            0,
            Vec::new(),
            Vec::new(),
            calibration.shift.clone(),
            calibration.scale.clone(),
        )
        .unwrap();
        index.add_2d(&corpus[start * DIM..end * DIM], DIM).unwrap();
        index.prepare();
        assert_bit_plane_layout(
            &index.to_bytes(),
            &format!("bit_width {bit_width} node shard {start}..{end}"),
        );
        let labels = (start as u64..end as u64).collect();
        shards.push(serve_node(index, labels).await);
    }
    let (shard_zero_address, shard_zero_id) = shards[0].clone();

    let table = NodeTable::new(
        shards
            .into_iter()
            .map(|(address, index_id)| ShardConfig::with_index(address, index_id))
            .collect(),
    );
    let in_process = ClusteredTurboVecBackend::in_process(CoordinatorService::new(table.clone()));
    let external_address = serve_coordinator(CoordinatorService::new(table)).await;
    let external =
        ClusteredTurboVecBackend::external(&external_address, pipestream_search::MAX_MESSAGE_BYTES)
            .unwrap();

    PlanesCluster {
        bit_width,
        embedded,
        shard_zero_embedded,
        shard_zero_address,
        shard_zero_id,
        in_process,
        external,
    }
}

fn corpus_with_tied_rows(queries: &[f32]) -> Vec<f32> {
    let mut corpus = harness::unit_vectors(TOTAL_ROWS, DIM, 0x5EED_CAFE);
    for (query, vector) in queries.chunks(DIM).enumerate() {
        for row in tied_rows(query) {
            corpus[row * DIM..(row + 1) * DIM].copy_from_slice(vector);
        }
    }
    corpus
}

fn label_list_case() -> FilterCase {
    let admitted: Vec<u64> = (0..240).map(|step| step * 273).collect();
    let mut mask = vec![false; TOTAL_ROWS];
    for &label in &admitted {
        mask[label as usize] = true;
    }
    FilterCase {
        name: "label list",
        mask: Some(mask),
        clustered: Some(ClusteredLabelFilter::Labels(admitted)),
    }
}

/// Every third id, sent as bitmaps whose cuts do not line up with the shard cut.
fn bitmap_case() -> FilterCase {
    let product_cuts = [0, 20_113, 47_999, TOTAL_ROWS];
    let bitmaps = product_cuts
        .windows(2)
        .map(|pair| build_bitmap(pair[0], pair[1], |label| label % 3 == 0))
        .collect();
    let mut mask = vec![false; TOTAL_ROWS];
    mask.iter_mut()
        .step_by(3)
        .for_each(|admitted| *admitted = true);
    FilterCase {
        name: "bitmaps",
        mask: Some(mask),
        clustered: Some(ClusteredLabelFilter::Bitmaps(bitmaps)),
    }
}

/// The single node answers for shard zero alone, so it is held to the embedded index
/// of that shard; both clustered transports are held to the embedded index of all rows.
async fn assert_surfaces_agree(cluster: &PlanesCluster, queries: &[f32], case: &FilterCase) {
    let what = format!("bit_width {} {}", cluster.bit_width, case.name);
    let mask = case.mask.as_deref();

    let shard_mask = mask.map(|mask| &mask[..SHARD_ZERO_ROWS]);
    let shard_slots = shard_mask.map_or_else(Vec::new, |mask| {
        (0..SHARD_ZERO_ROWS as u64)
            .filter(|&slot| mask[slot as usize])
            .collect()
    });
    let shard_expected = embedded_ranking(&cluster.shard_zero_embedded, queries, shard_mask);
    assert_well_formed(
        &shard_expected,
        SHARD_ZERO_ROWS,
        shard_mask,
        &format!("{what} embedded shard zero"),
    );
    assert_eq!(
        node_unary_ranking(cluster, queries, shard_slots).await,
        shard_expected,
        "{what} node unary"
    );

    let expected = embedded_ranking(&cluster.embedded, queries, mask);
    assert_well_formed(&expected, TOTAL_ROWS, mask, &format!("{what} embedded"));
    for (surface, backend) in [
        ("in-process", &cluster.in_process),
        ("external", &cluster.external),
    ] {
        let response = backend
            .search(
                queries.to_vec(),
                K as u32,
                case.clustered.clone(),
                None,
                false,
            )
            .await
            .unwrap();
        assert_eq!(
            clustered_ranking(response),
            expected,
            "{what} {surface} clustered"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bit_plane_shards_agree_across_embedded_node_and_clustered_transports() {
    let queries = harness::unit_vectors(QUERY_COUNT, DIM, 0x5EED_BEEF);
    let corpus = corpus_with_tied_rows(&queries);
    let unfiltered = FilterCase {
        name: "unfiltered",
        mask: None,
        clustered: None,
    };
    let cases = [unfiltered, label_list_case(), bitmap_case()];
    for bit_width in [4, 2] {
        let cluster = build_planes_cluster(&corpus, bit_width).await;
        for case in &cases {
            assert_surfaces_agree(&cluster, queries.as_slice(), case).await;
        }
    }
}
