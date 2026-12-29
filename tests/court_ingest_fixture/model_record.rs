//! The embeddings file's model record: a run whose record names another
//! model than the shards hold is refused before anything is ingested.

use pipestream_search::demo::court::Provenance;

use super::*;

/// Record `model` as the maker of the fixture's embeddings file.
pub(super) fn write_record(dir: &Path, model: &str) {
    let digest = "0".repeat(64);
    Provenance {
        model: model.to_string(),
        dims: DIM as u32,
        records: ROWS as u64,
        safetensors_sha256: digest.clone(),
        tokenizer_sha256: digest,
        skipped: None,
    }
    .write(&dir.join("embeddings.bin"))
    .unwrap();
}

/// Embeddings recorded as another model's are refused before any shard is
/// built.
#[test]
fn the_local_path_refuses_embeddings_of_another_model() {
    let dir = scratch("local-other-model");
    write_fixture(&dir);
    write_record(&dir, "other-model");
    let stderr = court_ingest_failure(&dir, &local_args(&dir));
    assert!(
        stderr.contains("other-model") && stderr.contains("each in-process node is bound to"),
        "stderr:\n{stderr}"
    );
    assert!(!dir.join("shards").join("shard-0.tv").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// The remote path refuses a node whose model is not the recorded one, and
/// sends it nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_remote_path_refuses_a_node_of_another_model() {
    let dir = scratch("remote-other-model");
    write_fixture(&dir);
    write_record(&dir, "other-model");
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let path = dir.join("shard-0.tv");
    let (addr, task) = harness::start_empty_node(shard_config(&analysis, 0, path)).await;
    let node = addr.trim_start_matches("http://").to_string();
    let args = [
        format!("--nodes={node}"),
        format!("--analysis-addr={analysis}"),
    ];
    let stderr = court_ingest_failure(&dir, &args);
    assert!(
        stderr.contains("other-model")
            && stderr.contains("but shard 0 at")
            && stderr.contains("is bound to"),
        "stderr:\n{stderr}"
    );
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!((health.bm25_docs, health.num_vectors), (0, 0));
    task.abort();
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

/// A record and an `--embedding-model` flag that name different models:
/// the remote path refuses, naming both, and sends the node nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_remote_path_refuses_a_flag_that_differs_from_the_record() {
    let dir = scratch("remote-flag-differs");
    write_fixture(&dir);
    write_record(&dir, MODEL);
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let path = dir.join("shard-0.tv");
    let (addr, task) = harness::start_empty_node(shard_config(&analysis, 0, path)).await;
    let node = addr.trim_start_matches("http://").to_string();
    let args = [
        format!("--nodes={node}"),
        format!("--analysis-addr={analysis}"),
        "--embedding-model=flag-model".to_string(),
    ];
    let stderr = court_ingest_failure(&dir, &args);
    assert!(
        stderr.contains("flag-model")
            && stderr.contains("but the embeddings file's record says")
            && stderr.contains(MODEL),
        "stderr:\n{stderr}"
    );
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!((health.bm25_docs, health.num_vectors), (0, 0));
    task.abort();
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

/// No record, and an `--embedding-model` flag that the node does not hold:
/// the remote path refuses before it sends any document, so the shard can be
/// filled by the next run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_remote_path_refuses_a_flag_the_node_does_not_hold() {
    let dir = scratch("remote-flag-node");
    write_fixture(&dir);
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let path = dir.join("shard-0.tv");
    let (addr, task) = harness::start_empty_node(shard_config(&analysis, 0, path)).await;
    let node = addr.trim_start_matches("http://").to_string();
    let args = [
        format!("--nodes={node}"),
        format!("--analysis-addr={analysis}"),
        "--embedding-model=flag-model".to_string(),
    ];
    let stderr = court_ingest_failure(&dir, &args);
    assert!(
        stderr.contains("flag-model") && stderr.contains(MODEL),
        "stderr:\n{stderr}"
    );
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!((health.bm25_docs, health.num_vectors), (0, 0));
    task.abort();
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

/// The chunks file lost its last lines, and the record still says how many
/// chunks were embedded. The remote path refuses to build a short index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_remote_path_refuses_a_chunks_file_cut_short() {
    let dir = scratch("remote-cut-short");
    write_fixture(&dir);
    write_record(&dir, MODEL);
    let chunks = std::fs::read_to_string(dir.join("chunks.ndjson")).unwrap();
    let cut: String = chunks.lines().take(200).map(|l| format!("{l}\n")).collect();
    std::fs::write(dir.join("chunks.ndjson"), cut).unwrap();
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let path = dir.join("shard-0.tv");
    let (addr, task) = harness::start_empty_node(shard_config(&analysis, 0, path)).await;
    let node = addr.trim_start_matches("http://").to_string();
    let args = [
        format!("--nodes={node}"),
        format!("--analysis-addr={analysis}"),
    ];
    let stderr = court_ingest_failure(&dir, &args);
    assert!(
        stderr.contains("says 320 embeddings, but the run has 200 rows"),
        "stderr:\n{stderr}"
    );
    task.abort();
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
