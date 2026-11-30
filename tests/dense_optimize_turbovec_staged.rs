//! Hardware-gated 34,000-row `EmbeddedTurboVec` staged `OptimizeDensePolicy`
//! integration test (`harness = false` so hosts without 4-bit bit-plane SIMD
//! report `1 ignored` rather than silently passing).

mod common;

use std::time::Instant;

use common::{start_node, unit_vectors};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{fit_calibration, seeded_index};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddVectorsRequest, DenseExecutionMode as Mode,
    DenseFilterStrategy, DensePrecisionRequest, DenseQuery, DenseScorePrecision, DenseTechnique,
    OptimizeDensePolicyRequest, QueryRequest, SearchQuery, SelectionQuery,
};
use tonic::Request;

const TEST_NAME: &str = "turbovec_optimize_installs_and_serves_staged_auto";
const TV_DIM: usize = 128;
const ROWS: usize = 34_000;

fn host_reads_4bit_planes() -> bool {
    #[cfg(target_arch = "aarch64")]
    {
        std::arch::is_aarch64_feature_detected!("dotprod")
    }
    #[cfg(target_arch = "x86_64")]
    {
        std::arch::is_x86_feature_detected!("avx512vbmi")
            && std::arch::is_x86_feature_detected!("avx512vnni")
            && std::arch::is_x86_feature_detected!("avx512bw")
            && std::arch::is_x86_feature_detected!("avx512f")
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    {
        false
    }
}

async fn send_vectors(addr: &str, vectors: Vec<f32>) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let batches: Vec<AddVectorsRequest> = vectors
        .chunks(10_000 * TV_DIM)
        .map(|chunk| AddVectorsRequest {
            materialized_rows: Vec::new(),
            vectors: chunk.to_vec(),
            dim: TV_DIM as u32,
        })
        .collect();
    client
        .add_vectors(tokio_stream::iter(batches))
        .await
        .unwrap();
}

async fn assert_staged_auto_serves(coord: &CoordinatorServiceImpl) {
    for prec in [
        DensePrecisionRequest::Quantized,
        DensePrecisionRequest::Fp32,
    ] {
        let req = QueryRequest {
            k: 10,
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Search(SearchQuery {
                    id: "vec".into(),
                    query: Some(search_query::Query::Dense(DenseQuery {
                        vector: unit_vectors(1, TV_DIM, 0x0971_0003),
                        execution_mode: Mode::Auto as i32,
                        precision: prec as i32,
                        ..Default::default()
                    })),
                })),
            }),
            ..Default::default()
        };
        let outcome = coord
            .query(Request::new(req))
            .await
            .unwrap()
            .into_inner()
            .dense_execution
            .unwrap();
        assert!(outcome.policy_qualified, "precision={prec:?}: {outcome:?}");
        assert_eq!(outcome.resolved_mode, Mode::Balanced as i32);
        assert_eq!(outcome.filter_strategy, DenseFilterStrategy::Default as i32);
        assert!(
            outcome
                .techniques
                .iter()
                .any(|t| t.technique == DenseTechnique::BitplaneStaged as i32),
            "precision={prec:?} techniques={:?}",
            outcome.techniques
        );
    }
}

async fn run_staged_turbovec_optimize() {
    let corpus = unit_vectors(ROWS, TV_DIM, 0x7B04_0001);
    let (shift, scale) = fit_calibration(TV_DIM, 4, &corpus[..1024 * TV_DIM]);
    let (addr, handle) = start_node(
        seeded_index(TV_DIM, 4, &shift, &scale),
        NodeConfig::default(),
    )
    .await;
    send_vectors(&addr, corpus).await;

    let dir = std::env::temp_dir().join(format!("dense-opt-tv-staged-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator =
        CoordinatorServiceImpl::new(vec![addr]).with_dense_execution_policy_at(path.clone(), None);
    let req = OptimizeDensePolicyRequest {
        policy_id: "tv-opt".into(),
        embedding_model: "test".into(),
        target_recall_ppm: 500_000,
        k: vec![10],
        query_vectors: unit_vectors(4, TV_DIM, 0x7B04_0002),
        max_runtime_ms: 120_000,
        install: true,
        ..Default::default()
    };
    let resp = SearchService::optimize_dense_policy(&coordinator, Request::new(req))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.installed && !resp.truncated);
    let doc = resp.policy.unwrap();
    for out_prec in [DenseScorePrecision::Quantized, DenseScorePrecision::Fp32] {
        assert!(doc.points.iter().any(|p| {
            p.output_precision == out_prec as i32
                && p.technique == DenseTechnique::BitplaneStaged as i32
                && p.filter_strategy == DenseFilterStrategy::Default as i32
        }));
    }
    assert_staged_auto_serves(&coordinator).await;
    let _ = std::fs::remove_dir_all(dir);
    handle.abort();
}

fn filter_matches(args: &[String]) -> bool {
    let mut iter = args.iter();
    let mut filters = Vec::new();
    while let Some(arg) = iter.next() {
        if arg == "--skip" || arg == "--test-threads" || arg == "--format" || arg == "--color" {
            let _ = iter.next();
            continue;
        }
        if !arg.starts_with('-') {
            filters.push(arg.as_str());
        }
    }
    filters.is_empty() || filters.iter().any(|f| TEST_NAME.contains(f))
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--list") {
        if filter_matches(&args) {
            println!("{TEST_NAME}: test");
        }
        return;
    }
    if !filter_matches(&args) {
        println!("\nrunning 0 tests\n");
        println!("test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 0.00s\n");
        return;
    }
    println!("\nrunning 1 test");
    if !host_reads_4bit_planes() {
        println!(
            "test {TEST_NAME} ... ignored, host lacks 4-bit bit-plane SIMD \
             (AVX-512 F/BW/VBMI/VNNI or aarch64 dotprod)\n"
        );
        println!("test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s\n");
        return;
    }
    let started = Instant::now();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(run_staged_turbovec_optimize());
    println!("test {TEST_NAME} ... ok\n");
    println!(
        "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in {:.2}s\n",
        started.elapsed().as_secs_f64()
    );
}
