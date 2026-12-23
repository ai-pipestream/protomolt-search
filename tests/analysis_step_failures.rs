//! A step the analysis sidecar reports as failed fails the request, with
//! a status by what caused it: INTERNAL for a defect on the server side,
//! a panic the sidecar contained among them, and INVALID_ARGUMENT only for
//! input over a limit or source bytes it refused. A step that declined the
//! document is not a failure. The mock reports the failed step and still
//! sends the complete graph, as the sidecar does, so a client that ignored
//! the step would answer from part of the analysis.

use pipestream_search::analyzer::{analyze_document, body_spec};
use pipestream_search::harness::mock_analysis::{start_mock_analysis_failing_step, FAILING_TEXT};
use tonic::Code;
use turbo_client::proto::result::LayerErrorKind;

/// The status the remote analysis of a failing and of a plain document
/// gets from a sidecar that fails one step with `kind`.
async fn outcome(kind: LayerErrorKind) -> (Result<(), tonic::Status>, Result<(), tonic::Status>) {
    let (addr, server) = start_mock_analysis_failing_step(kind).await;
    let spec = body_spec();
    let failing = format!("a {FAILING_TEXT} here");
    let failed = analyze_document(&addr, &failing, Some(&spec))
        .await
        .map(drop);
    let plain = analyze_document(&addr, "plain words", Some(&spec))
        .await
        .map(drop);
    server.abort();
    (failed, plain)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_step_fails_the_request_by_its_cause() {
    let cases = [
        (LayerErrorKind::Panic, Code::Internal),
        (LayerErrorKind::Annotator, Code::Internal),
        (LayerErrorKind::Missing, Code::Internal),
        (LayerErrorKind::Unspecified, Code::Internal),
        (LayerErrorKind::Limit, Code::InvalidArgument),
        (LayerErrorKind::Source, Code::InvalidArgument),
    ];
    for (kind, code) in cases {
        let (failed, plain) = outcome(kind).await;
        let status = failed.expect_err(kind.as_str_name());
        assert_eq!(status.code(), code, "{kind:?}: {status:?}");
        assert!(
            status.message().contains("test:fragile")
                && status.message().contains(kind.as_str_name()),
            "{kind:?}: {status:?}"
        );
        plain.unwrap_or_else(|s| panic!("{kind:?}: the plain document failed: {s:?}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declined_or_upstream_skipped_step_is_not_a_failure() {
    for kind in [LayerErrorKind::Declined, LayerErrorKind::Upstream] {
        let (failed, plain) = outcome(kind).await;
        failed.unwrap_or_else(|s| panic!("{kind:?}: {s:?}"));
        plain.unwrap_or_else(|s| panic!("{kind:?}: {s:?}"));
    }
}
