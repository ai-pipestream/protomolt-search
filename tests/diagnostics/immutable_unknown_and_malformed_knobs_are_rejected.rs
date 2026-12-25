//! Moved from `diagnostics.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immutable_unknown_and_malformed_knobs_are_rejected() {
    let dir = tempdir("reject");
    let (node, _handle) = start_empty_node(config(dir.join("r.tv"))).await;
    let mut diag = DiagnosticsServiceClient::new(channel(&node).await);
    let set = |name: &str, value: &str| SetRuntimeKnobRequest {
        name: name.into(),
        value: value.into(),
    };
    let fixed = diag
        .set_runtime_knob(set("chunk_blocks", "4"))
        .await
        .unwrap_err();
    assert_eq!(fixed.code(), Code::FailedPrecondition);
    assert!(
        fixed.message().contains("chunk_blocks"),
        "{}",
        fixed.message()
    );
    let unknown = diag.set_runtime_knob(set("max_k", "5")).await.unwrap_err();
    assert_eq!(unknown.code(), Code::InvalidArgument);
    assert!(unknown.message().contains("max_k"), "{}", unknown.message());
    let bad = diag
        .set_runtime_knob(set("floor_delta", "wide"))
        .await
        .unwrap_err();
    assert_eq!(bad.code(), Code::InvalidArgument);
    assert!(bad.message().contains("floor_delta"), "{}", bad.message());
    let still = diag
        .get_runtime_knobs(GetRuntimeKnobsRequest {})
        .await
        .unwrap()
        .into_inner();
    let delta = still
        .knobs
        .iter()
        .find(|k| k.name == "floor_delta")
        .unwrap();
    assert_eq!(delta.value, "0");
}
