//! The console's search page builds its requests in the browser
//! (src/bin/console-ui/search-request.js and the A/B presets in
//! search-live.js). This test runs that code under Node
//! (tests/console_ui_requests.mjs), decodes what it builds through the
//! console's own proto3 JSON transcoding, and sends it to a real
//! coordinator over a real node whose vector field holds `model-a`: the
//! dense, hybrid (composite) and boolean queries and the hybrid A/B
//! variant. Each names the model its query vector came from: the one the
//! embedder reports, or the one typed for a pasted vector. A pasted vector
//! with no model is refused in the page, and a vector from another model
//! is refused by the node with both named.
//!
//! Node must be on PATH; the test fails, naming it, when it is not.

mod common;

use common::{fit_calibration, start_node, unit_vectors};
use pipestream_search::console::{descriptor_pool, json_to_message_bytes};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{seeded_index, stated_embedding};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{AddVectorsRequest, QueryRequest, VariantSearchRequest};
use prost::Message;
use serde_json::{json, Value};
use tonic::{Code, Request, Status};

const DIM: usize = 16;
const ROWS: usize = 12;
const MODEL: &str = "model-a";

type Node = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// One shard whose vector field holds `MODEL`, behind a coordinator whose
/// lexical leaves go to the in-repo analysis sidecar (the page names no
/// analysis spec, as a served console does not).
async fn cluster() -> (CoordinatorServiceImpl, Node) {
    let (analysis, _analysis) = common::mock::start_mock_analysis().await;
    let corpus = unit_vectors(ROWS, DIM, 0xC0_501E);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let (addr, handle) = start_node(
        seeded_index(DIM, 4, &shift, &scale),
        stated_embedding(MODEL, DIM),
    )
    .await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let batch = AddVectorsRequest {
        materialized_rows: Vec::new(),
        vectors: corpus,
        dim: DIM as u32,
    };
    client
        .add_vectors(tokio_stream::iter([batch]))
        .await
        .unwrap();
    let coordinator =
        CoordinatorServiceImpl::new(vec![addr]).with_bm25(Some(analysis), Default::default());
    (coordinator, handle)
}

/// What the page builds for `form`: `{dense, hybrid, boolean, variant}`,
/// each `{request}` or `{error}`, plus the model input's final value.
fn page_requests(form: Value) -> Value {
    let root = env!("CARGO_MANIFEST_DIR");
    let output = std::process::Command::new("node")
        .arg("tests/console_ui_requests.mjs")
        .current_dir(root)
        .env("CONSOLE_FORM", form.to_string())
        .output()
        .unwrap_or_else(|e| {
            panic!("node is required to run the console UI's request builder: {e}")
        });
    assert!(
        output.status.success(),
        "the console UI driver failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("the driver prints one JSON object")
}

fn decode<M: Message + Default>(name: &str, request: &Value) -> M {
    let descriptor = descriptor_pool()
        .get_message_by_name(name)
        .unwrap_or_else(|| panic!("{name} is in the console's descriptors"));
    let bytes = json_to_message_bytes(&descriptor, request.to_string().as_bytes())
        .unwrap_or_else(|e| panic!("the console transcodes the page's {name}: {e}"));
    M::decode(bytes.as_slice()).unwrap()
}

/// Send every request the page built; each outcome by its name.
async fn send(
    coordinator: &CoordinatorServiceImpl,
    built: &Value,
) -> Vec<(String, Result<usize, Status>)> {
    let mut outcomes = Vec::new();
    for shape in ["dense", "hybrid", "boolean"] {
        let request = &built[shape]["request"];
        assert!(request.is_object(), "{shape}: {}", built[shape]);
        let query: QueryRequest = decode("ai.protomolt.search.v1.QueryRequest", request);
        let outcome = coordinator
            .query(Request::new(query))
            .await
            .map(|r| r.into_inner().hits.len());
        outcomes.push((shape.to_string(), outcome));
    }
    let request = &built["variant"]["request"];
    assert!(request.is_object(), "variant: {}", built["variant"]);
    let variant: VariantSearchRequest =
        decode("ai.protomolt.search.v1.VariantSearchRequest", request);
    let outcome = coordinator
        .variant_search(Request::new(variant))
        .await
        .map(|r| r.into_inner().results.len());
    outcomes.push(("variant".to_string(), outcome));
    outcomes
}

fn form(extra: Value) -> Value {
    let mut form = json!({
        "q": "court opinion",
        "k": "3",
        "fusion": "rrf",
        "exec-mode": "DENSE_EXECUTION_MODE_EXHAUSTIVE",
        "vector-field": "vector",
    });
    for (key, value) in extra.as_object().unwrap() {
        form[key] = value.clone();
    }
    form
}

fn query_vector() -> Vec<f32> {
    unit_vectors(1, DIM, 0xC0_501F)
}

#[tokio::test]
async fn a_pasted_vector_with_its_typed_model_is_served_on_every_query_shape() {
    let (coordinator, _node) = cluster().await;
    let pasted = serde_json::to_string(&query_vector()).unwrap();
    let built = page_requests(form(json!({ "vector": pasted, "vector-model": MODEL })));
    for (shape, outcome) in send(&coordinator, &built).await {
        let hits = outcome.unwrap_or_else(|s| panic!("{shape}: {s}"));
        assert!(hits > 0, "{shape} found nothing");
    }
}

#[tokio::test]
async fn an_embedded_query_names_the_model_the_embedder_reports() {
    let (coordinator, _node) = cluster().await;
    let embedded = json!({ "vector": query_vector(), "model": MODEL });
    let built = page_requests(form(
        json!({ "embedded": embedded, "vector-model": "typed-earlier" }),
    ));
    assert_eq!(
        built["model_field"], MODEL,
        "the embedder's answer fills the model input"
    );
    for (shape, outcome) in send(&coordinator, &built).await {
        let hits = outcome.unwrap_or_else(|s| panic!("{shape}: {s}"));
        assert!(hits > 0, "{shape} found nothing");
    }
}

#[tokio::test]
async fn a_vector_from_another_model_is_refused_by_the_node_with_both_named() {
    let (coordinator, _node) = cluster().await;
    let embedded = json!({ "vector": query_vector(), "model": "model-b" });
    let built = page_requests(form(json!({ "embedded": embedded })));
    for (shape, outcome) in send(&coordinator, &built).await {
        let status = outcome.expect_err(&shape);
        assert_eq!(status.code(), Code::FailedPrecondition, "{shape}: {status}");
        assert!(
            status.message().contains(MODEL) && status.message().contains("model-b"),
            "{shape}: {status}"
        );
    }
}

/// After an embedded query the model input holds the embedder's model. A
/// vector pasted next may come from any model, so the input is cleared and
/// the page waits for the pasted vector's model instead of labelling it
/// with the embedder's.
#[test]
fn a_vector_pasted_after_an_embedded_query_does_not_keep_the_embedders_model() {
    let embedded = json!({ "vector": query_vector(), "model": MODEL });
    let pasted = serde_json::to_string(&unit_vectors(1, DIM, 0xC0_5020)).unwrap();
    let built = page_requests(form(json!({ "embedded": embedded, "paste_after": pasted })));
    assert_eq!(built["model_field"], "", "the embedder's model is cleared");
    for shape in ["dense", "hybrid", "boolean", "variant"] {
        let error = built[shape]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("{shape} was built: {}", built[shape]));
        assert!(error.contains("embedding model"), "{shape}: {error}");
    }
}

#[test]
fn a_pasted_vector_without_a_model_is_refused_in_the_page() {
    let pasted = serde_json::to_string(&query_vector()).unwrap();
    let built = page_requests(form(json!({ "vector": pasted })));
    for shape in ["dense", "hybrid", "boolean", "variant"] {
        let error = built[shape]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("{shape}: {}", built[shape]));
        assert!(error.contains("embedding model"), "{shape}: {error}");
    }
}

/// The console UI modules' own checks (tests/console_ui.mjs) run here too,
/// so a change to the page's request pieces is checked wherever the Rust
/// tests run.
#[test]
fn the_console_ui_module_checks_pass() {
    let output = std::process::Command::new("node")
        .arg("tests/console_ui.mjs")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap_or_else(|e| panic!("node is required to run tests/console_ui.mjs: {e}"));
    assert!(
        output.status.success(),
        "tests/console_ui.mjs failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
