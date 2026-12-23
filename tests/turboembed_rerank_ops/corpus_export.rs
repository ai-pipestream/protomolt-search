//! The corpus statistics a node's flush exports to turbo-kserve, read
//! from the header the vocabulary service receives.

use super::vocab_mock::*;
use super::*;
use pipestream_search::pb::node_service_server::NodeService;
use pipestream_search::pb::FlushRequest;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_files_corpus_statistics_under_the_corpus_language() {
    let dir = tempdir("corpus_export");
    let recorded = Arc::new(Mutex::new(RecordedCallMeta::default()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let service = TurboVocabularyServiceServer::new(LoopbackVocabServer {
        expected_bearer: String::new(),
        recorded: Arc::clone(&recorded),
    });
    let server = tokio::spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let node = Arc::new(NodeServiceImpl::new(
        None,
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            analysis_addr: Some(TURBO_ANALYSIS_BACKEND.to_string()),
            index_path: Some(dir.join("shard.tv")),
            vocab_kserve_endpoint: Some(addr),
            ..Default::default()
        },
    ));
    let documents = [
        "Maritime appeals docket entry.",
        "The appellate court heard the maritime appeals.",
    ]
    .map(|text| AddDocumentsRequest {
        text: text.into(),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    let added = NodeLink::local(Arc::clone(&node))
        .add_documents(tokio_stream::iter(documents))
        .await
        .unwrap()
        .into_inner()
        .added;
    assert_eq!(added, 2);
    NodeService::flush(&*node, Request::new(FlushRequest {}))
        .await
        .unwrap();
    server.abort();
    let headers = recorded.lock().unwrap().corpus_headers.clone();
    assert_eq!(headers, [("en".to_string(), "shard-vocab".to_string())]);
}
