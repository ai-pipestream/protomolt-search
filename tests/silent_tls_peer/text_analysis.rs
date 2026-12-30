//! The calls to the server that analyzes text, makes vectors and ranks again.

use pipestream_search::analyzer::{analyze_document, embed_text, AnalyzeStream};
use tonic::Code;

use super::*;

/// `call` ends, with an error that says that its server is not there, and then reaches
/// it: this one has none of the services, which `answer` says.
async fn ends_and_reaches<F: Future<Output = Code>>(
    what: &str,
    answer: Code,
    call: impl Fn(String) -> F,
) {
    let (gate, _dir) = gated_node("silent-tls-analysis").await;
    let first = tokio::time::timeout(LONG, call(gate.addr.clone())).await;
    let first = first.unwrap_or_else(|_| panic!("{what} waits for the dead handshake for good"));
    assert_eq!(first, Code::Unavailable, "{what}");
    assert_eq!(gate.silent.load(Ordering::SeqCst), 0, "{what}");
    reached(what, || async { call(gate.addr.clone()).await == answer }).await;
}

/// Each on a connection of its own, side by side.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analysis_and_embedding_reach_their_server_again() {
    tokio::join!(
        ends_and_reaches(
            "the analysis of a text",
            Code::Unimplemented,
            |addr| async move {
                let analyzed = analyze_document(&addr, "some text", None).await;
                analyzed.map_or_else(|status| status.code(), |_| Code::Ok)
            }
        ),
        ends_and_reaches(
            "the analysis of a stream",
            Code::Unimplemented,
            |addr| async move {
                let stream = AnalyzeStream::open(&addr, None).await;
                stream.map_or_else(|status| status.code(), |_| Code::Ok)
            }
        ),
        // Its client has no error of its own for a service that is missing.
        ends_and_reaches("the vector of a text", Code::Internal, |addr| async move {
            let vector = embed_text(&addr, "some text").await;
            vector.map_or_else(|status| status.code(), |_| Code::Ok)
        }),
    );
}
