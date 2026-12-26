//! Text whose document names no analyzer, beside text of the same field under
//! a named one. One of the two would be found under neither, so the shard
//! refuses the second document and keeps what it has.

use pipestream_search::analyzer::TURBO_ANALYSIS_BACKEND;

use super::*;

/// A document whose text names `analysis`.
fn body(text: &str, analysis: Option<AnalysisSpec>) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: text.into(),
        analysis,
        ..document(2000, None)
    }
}

/// A shard that sealed a whole row with `first`, on a backend that analyzes
/// text without a named analyzer too.
async fn shard_with(directory: &Path, first: AddDocumentsRequest) -> Client {
    let config = NodeConfig {
        analysis_addr: Some(TURBO_ANALYSIS_BACKEND.to_string()),
        ..config(directory, &["body", "title"], true)
    };
    let (_, mut shard) = serve_config(config).await;
    calibrate(&mut shard).await;
    add_document(&mut shard, first).await.unwrap();
    add_vector(&mut shard).await;
    flush(&mut shard).await;
    shard
}

/// `shard` refuses `document`, and then takes `next` and seals it.
async fn refuses_then_takes(
    shard: &mut Client,
    document: AddDocumentsRequest,
    next: AddDocumentsRequest,
) {
    let refused = add_document(shard, document).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(refused.message().contains("names no analyzer"), "{refused}");
    assert_eq!(rows(shard).await, (1, 1));
    add_document(shard, next).await.unwrap();
    add_vector(shard).await;
    flush(shard).await;
    assert_eq!(rows(shard).await, (2, 2));
}

#[tokio::test]
async fn a_named_analyzer_after_sealed_text_without_one_is_refused() {
    let directory = directory("named-second");
    let mut shard = shard_with(&directory, body("Hello World", None)).await;
    let named = body("Hello World", Some(cased_body_spec()));
    refuses_then_takes(&mut shard, named, body("Hello again", None)).await;
}

#[tokio::test]
async fn text_without_an_analyzer_after_a_sealed_one_is_refused() {
    let directory = directory("named-first");
    let named = body("Hello World", Some(body_spec()));
    let mut shard = shard_with(&directory, named.clone()).await;
    refuses_then_takes(&mut shard, body("Hello again", None), named).await;
}

/// The same for a second text field. A document that leaves the field out says
/// nothing about its analyzer.
#[tokio::test]
async fn a_title_without_an_analyzer_after_a_sealed_one_is_refused() {
    let directory = directory("title-second");
    let titled = document(2000, Some(("late", body_spec())));
    let mut shard = shard_with(&directory, titled.clone()).await;
    let mut unnamed = titled.clone();
    unnamed.fields[0].analysis = None;
    refuses_then_takes(&mut shard, unnamed, document(2001, None)).await;
}
