//! Searches of a process whose rows cannot come back from its log, because
//! the analysis server is away, and of the one after it.

use pipestream_search::pb::{QueryIssueReason, QueryStatus, SearchResponse};
use tonic::{Code, Status};

use super::*;

async fn search(coord: &str, partial: Option<bool>) -> Result<SearchResponse, Status> {
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: "multiprocess-unit-vectors".into(),
        k: 10,
        vector: unit_vectors(1, DIM, 0x9C33_4000),
        allow_partial_results: partial,
        ..Default::default()
    };
    let mut client = SearchServiceClient::connect(coord.to_string())
        .await
        .unwrap();
    client.search(request).await.map(|found| found.into_inner())
}

/// Write one row that a flush seals, another behind it, and a document whose
/// vector does not come.
async fn write_rows(node: &str) {
    let mut client = NodeServiceClient::connect(node.to_string()).await.unwrap();
    let calibration = pipestream_search::harness::embedded_backend_request(
        DIM,
        BIT_WIDTH,
        &[0.0; DIM],
        &[1.0; DIM],
    );
    client.configure_vector_backend(calibration).await.unwrap();
    for row in 0..3u64 {
        let document = AddDocumentsRequest {
            text: format!("row {row}"),
            analysis: Some(pipestream_search::analyzer::body_spec()),
            ..Default::default()
        };
        client
            .add_documents(tokio_stream::iter([document]))
            .await
            .unwrap();
        if row < 2 {
            let vector = unit_vectors(1, DIM, 0x9C33_4000 + row);
            assert_eq!(add_vectors_in_one_call(&mut client, vector).await, row);
        }
        if row == 0 {
            client.flush(FlushRequest {}).await.unwrap();
        }
    }
}

fn found(answer: &SearchResponse) -> Vec<u64> {
    answer.hits.iter().map(|hit| hit.vector_id).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_says_so_while_the_rows_of_a_process_cannot_come_back() {
    let dir = test_dir("coming_back");
    let held = [held_port::hold(), held_port::hold(), held_port::hold()];
    let [port, coord, nobody] = held.each_ref().map(|held| held.addr.port());
    let addr = format!("127.0.0.1:{port}");
    let node = format!("http://{addr}");
    let analyzing = |server: String| {
        let mut args = node_args(port, &dir.join("shard.tv"), 0);
        args.push(format!("--analysis-addr={server}"));
        args
    };
    let _coordinator = Proc::spawn(&[
        "--role=coordinator".into(),
        format!("--coord-listen=127.0.0.1:{coord}"),
        format!("--nodes={addr}"),
    ]);
    let coord = format!("http://127.0.0.1:{coord}");
    let first = Proc::spawn(&analyzing("native".into()));
    wait_ready(&addr).await;
    write_rows(&node).await;
    first.terminate();

    // Nobody listens there.
    let away = format!("http://127.0.0.1:{nobody}");
    let second = Proc::spawn(&analyzing(away));
    wait_ready(&addr).await;
    let partial = search(&coord, None).await.unwrap();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(found(&partial), [0]);
    let [issue] = &partial.issues[..] else {
        panic!("{:?}", partial.issues);
    };
    assert_eq!(issue.reason, QueryIssueReason::RowsComingBack as i32);
    assert_eq!(issue.shard, Some(0));
    assert!(issue.detail.contains("2 rows"), "{}", issue.detail);
    let refused = search(&coord, Some(false)).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    assert!(refused.message().contains("2 rows"), "{refused}");
    second.terminate();

    let _third = Proc::spawn(&analyzing("native".into()));
    wait_ready(&addr).await;
    let deadline = Instant::now() + Duration::from_secs(15);
    let whole = loop {
        match search(&coord, Some(false)).await {
            Ok(whole) => break whole,
            Err(error) => assert_eq!(error.code(), Code::Unavailable, "{error}"),
        }
        assert!(Instant::now() < deadline, "the rows do not come back");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(whole.status, QueryStatus::Success as i32);
    assert_eq!(found(&whole), [0, 1]);
    let _ = std::fs::remove_dir_all(&dir);
}
