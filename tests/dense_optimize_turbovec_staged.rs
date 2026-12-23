//! Hardware-gated 34,000-row `EmbeddedTurboVec` staged `OptimizeDensePolicy`
//! integration test. A libtest-compatible main (`harness = false`) decides at
//! run time whether this host searches the image in stages, so a host that
//! does not reports the test ignored, with the reason, rather than passing it.

mod common;

use common::policy::{assert_auto_follows, with_staged_faster};
use common::{start_node, unit_vectors};
use libtest_mimic::{Arguments, Completion, Failed, Trial};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::dense_policy::{DenseExecutionPolicy, RequestKey, MIN_MEASURED_QUERIES};
use pipestream_search::harness::{fit_calibration, seeded_index};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddVectorsRequest, DenseExecutionMode as Mode,
    DenseExecutionOutcome, DenseExecutionShape, DenseFilterStrategy, DensePrecisionRequest,
    DenseQuery, DenseScorePrecision, DenseTechnique, OptimizeDensePolicyRequest, QueryRequest,
    SearchQuery, SelectionQuery,
};
use pipestream_search::vector::embedded_turbovec_stages;
use tonic::Request;

const TEST_NAME: &str = "turbovec_optimize_installs_and_serves_staged_auto";
const TV_DIM: usize = 128;
const ROWS: usize = 34_000;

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

async fn run_auto(
    coord: &CoordinatorServiceImpl,
    precision: DensePrecisionRequest,
) -> DenseExecutionOutcome {
    let req = QueryRequest {
        k: 10,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "vec".into(),
                query: Some(search_query::Query::Dense(DenseQuery {
                    field: "vector".into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                    vector: unit_vectors(1, TV_DIM, 0x0971_0003),
                    execution_mode: Mode::Auto as i32,
                    precision: precision as i32,
                    ..Default::default()
                })),
            })),
        }),
        ..Default::default()
    };
    coord
        .query(Request::new(req))
        .await
        .unwrap()
        .into_inner()
        .dense_execution
        .unwrap()
}

const PRECISIONS: [(DensePrecisionRequest, DenseScorePrecision); 2] = [
    (
        DensePrecisionRequest::Quantized,
        DenseScorePrecision::Quantized,
    ),
    (DensePrecisionRequest::Fp32, DenseScorePrecision::Fp32),
];

/// `AUTO` on the coordinator that installed `installed` does what that
/// policy says at both precisions.
async fn assert_installed_policy_answers(
    coord: &CoordinatorServiceImpl,
    installed: &DenseExecutionPolicy,
) {
    for (request, output) in PRECISIONS {
        let key = RequestKey {
            k: 10,
            candidate_depth: 0,
            filter_selectivity_ppm: 1_000_000,
            output_precision: output,
            shape: DenseExecutionShape::Unary,
        };
        assert_auto_follows(installed, key, &run_auto(coord, request).await);
    }
}

async fn assert_staged_auto_serves(coord: &CoordinatorServiceImpl) {
    for (request, _) in PRECISIONS {
        let outcome = run_auto(coord, request).await;
        assert!(outcome.policy_qualified, "{request:?}: {outcome:?}");
        assert_eq!(outcome.resolved_mode, Mode::Balanced as i32);
        assert_eq!(outcome.filter_strategy, DenseFilterStrategy::Default as i32);
        assert!(
            outcome
                .techniques
                .iter()
                .any(|t| t.technique == DenseTechnique::BitplaneStaged as i32),
            "{request:?} techniques={:?}",
            outcome.techniques
        );
    }
}

async fn run_staged_turbovec_optimize() {
    let corpus = unit_vectors(ROWS, TV_DIM, 0x7B04_0001);
    let (shift, scale) = fit_calibration(TV_DIM, 4, &corpus[..1024 * TV_DIM]);
    let (addr, handle) = start_node(
        seeded_index(TV_DIM, 4, &shift, &scale),
        pipestream_search::harness::stated_embedding(
            pipestream_search::harness::TEST_MODEL,
            TV_DIM,
        ),
    )
    .await;
    send_vectors(&addr, corpus).await;

    let dir = std::env::temp_dir().join(format!("dense-opt-tv-staged-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let coordinator = CoordinatorServiceImpl::new(vec![addr.clone()])
        .with_dense_execution_policy_at(path.clone(), None);
    let req = OptimizeDensePolicyRequest {
        field: "vector".into(),
        policy_id: "tv-opt".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        target_recall_ppm: 500_000,
        k: vec![10],
        query_vectors: unit_vectors(MIN_MEASURED_QUERIES as usize, TV_DIM, 0x7B04_0002),
        max_runtime_ms: 120_000,
        install: true,
        ..Default::default()
    };
    let resp = SearchService::optimize_dense_policy(&coordinator, Request::new(req))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.installed);
    let doc = resp.policy.unwrap();
    for out_prec in [DenseScorePrecision::Quantized, DenseScorePrecision::Fp32] {
        assert!(doc.points.iter().any(|p| {
            p.output_precision == out_prec as i32
                && p.technique == DenseTechnique::BitplaneStaged as i32
                && p.filter_strategy == DenseFilterStrategy::Default as i32
                && p.measured_recall_ppm >= 500_000
        }));
    }
    let installed = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(installed.fingerprint(), resp.policy_fingerprint);
    assert_eq!(installed.policy_id(), "tv-opt");
    assert_installed_policy_answers(&coordinator, &installed).await;
    // Whether the engine's staged scan timed faster than its exhaustive scan
    // on this host decided the answers above. The staged points themselves
    // serve once their latencies are fixed.
    let serving = CoordinatorServiceImpl::new(vec![addr])
        .with_dense_execution_policy(with_staged_faster(doc));
    assert_staged_auto_serves(&serving).await;
    let _ = std::fs::remove_dir_all(dir);
    handle.abort();
}

fn run() -> Result<Completion, Failed> {
    if !embedded_turbovec_stages(ROWS, 4, TV_DIM) {
        return Ok(Completion::ignored_with(
            "this host does not search a 4-bit TurboVec image in stages \
             (turbovec has no bit-plane kernel for this CPU, or a TURBOVEC_* gate is off)",
        ));
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?
        .block_on(run_staged_turbovec_optimize());
    Ok(Completion::Completed)
}

/// libtest's flags that take the next argument as their value, so it is not
/// read as a filter.
const VALUE_FLAGS: [&str; 6] = [
    "--test-threads",
    "--logfile",
    "--skip",
    "--color",
    "--format",
    "-Z",
];

/// libtest's arguments for `trial`. libtest takes any number of positional
/// filters and runs a test any of them names; libtest-mimic takes one, so
/// the filters are set aside and the one that names `trial`, if any, is the
/// filter it gets.
fn arguments(trial: &Trial) -> Arguments {
    let mut argv = std::env::args_os();
    let mut flags: Vec<std::ffi::OsString> = argv.next().into_iter().collect();
    let mut filters = Vec::new();
    let mut positional_only = false;
    while let Some(arg) = argv.next() {
        let text = arg.to_string_lossy().into_owned();
        if positional_only || !text.starts_with('-') {
            filters.push(text);
        } else if text == "--" {
            positional_only = true;
        } else {
            flags.push(arg);
            if VALUE_FLAGS.contains(&text.as_str()) {
                flags.extend(argv.next());
            }
        }
    }
    let args = Arguments::from_iter(flags);
    let with = |filter: &String| Arguments {
        filter: Some(filter.clone()),
        ..args.clone()
    };
    let filter = filters
        .iter()
        .find(|filter| !with(filter).is_filtered_out(trial))
        .or(filters.first())
        .cloned();
    Arguments { filter, ..args }
}

fn main() {
    let trial = Trial::ignorable_test(TEST_NAME, run);
    let args = arguments(&trial);
    libtest_mimic::run(&args, vec![trial]).exit();
}
