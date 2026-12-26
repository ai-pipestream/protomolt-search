//! `--vector-backend`: the backend and its settings are named, never
//! assumed; every shard is set up with them before the first vector and must
//! report them back, and the end report states them.

use pipestream_search::hnsw::{HnswConfig, HNSW};
use pipestream_search::pb::GetVectorBackendRequest;

use super::*;

const HNSW_ARGS: [&str; 3] = [
    "--vector-backend=hnsw",
    "--hnsw-m=32",
    "--hnsw-ef-construction=400",
];

fn hnsw_args() -> Vec<String> {
    HNSW_ARGS.iter().map(|a| a.to_string()).collect()
}

/// The shard at `addr` reports the graph with m 32 and beam 400.
async fn assert_hnsw(addr: &str) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let config = client
        .get_vector_backend(GetVectorBackendRequest::default())
        .await
        .unwrap()
        .into_inner()
        .config
        .expect("a backend");
    assert_eq!(config.backend_kind, HNSW, "{addr}");
    let hnsw = HnswConfig::decode(&config.payload).unwrap();
    assert_eq!((hnsw.m, hnsw.ef_construction), (32, 400), "{addr}");
}

fn assert_reported(out: &std::process::Output) {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    for part in [
        "vector backend on 2 shards: hnsw, m 32, ef_construction 400",
        "vector backend: hnsw, m 32, ef_construction 400",
    ] {
        assert!(stderr.contains(part), "{part} missing from {stderr}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_remote_path_sets_up_the_named_graph() {
    let dir = scratch("remote-hnsw");
    write_fixture(&dir);
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let mut nodes = Vec::new();
    for (shard, first) in [0u64, 160].into_iter().enumerate() {
        let path = dir.join(format!("shard-{shard}.tv"));
        let config = NodeConfig {
            vector_backend: HNSW.to_string(),
            ..shard_config(&analysis, first, path)
        };
        nodes.push(harness::start_empty_node(config).await);
    }
    let list: Vec<&str> = nodes
        .iter()
        .map(|(addr, _)| addr.trim_start_matches("http://"))
        .collect();
    let mut args = vec![
        format!("--nodes={}", list.join(",")),
        format!("--embedding-model={}", super::MODEL),
        format!("--analysis-addr={analysis}"),
    ];
    args.extend(hnsw_args());
    assert_reported(&court_ingest_output(&dir, &args));
    for ((addr, task), ids) in nodes.into_iter().zip([0..160u64, 160..320]) {
        assert_hnsw(&addr).await;
        check_shard(&addr, ids).await;
        task.abort();
    }
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_local_path_persists_the_named_graph() {
    let dir = scratch("local-hnsw");
    write_fixture(&dir);
    write_record(&dir, MODEL);
    let mut args = local_args(&dir);
    args.extend(hnsw_args());
    assert_reported(&court_ingest_output(&dir, &args));
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    for (shard, ids) in [(0, 0..160u64), (1, 160..320u64)] {
        let path = dir.join("shards").join(format!("shard-{shard}.tv"));
        // The node is started naming the graph, as rebuild.sh does: the
        // backend a shard was set up with is part of its index.
        let config = NodeConfig {
            vector_backend: "hnsw".to_string(),
            ..shard_config(&analysis, ids.start, path.clone())
        };
        let (addr, task) = harness::start_opened_node(config).await;
        assert_hnsw(&addr).await;
        check_shard(&addr, ids.clone()).await;
        task.abort();
        check_spans(&path, ids.end - ids.start);
    }
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

/// No backend, an unknown one, or the graph without its settings: refused
/// before any shard is built.
#[test]
fn the_backend_and_its_settings_must_be_named() {
    let dir = scratch("backend-named");
    write_fixture(&dir);
    write_record(&dir, MODEL);
    let cases: [(&[&str], &str); 4] = [
        (&[], "--vector-backend=<value> is required"),
        (&["--vector-backend=faiss"], "name hnsw or turbovec"),
        (
            &["--vector-backend=hnsw", "--hnsw-ef-construction=400"],
            "--hnsw-m=<value> is required",
        ),
        (
            &["--vector-backend=hnsw", "--hnsw-m=32"],
            "--hnsw-ef-construction=<value> is required",
        ),
    ];
    for (extra, want) in cases {
        let mut args = local_args(&dir);
        args.extend(extra.iter().map(|a| a.to_string()));
        let out = court_ingest_raw(&dir, &args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{extra:?}: {stderr}");
        assert!(stderr.contains(want), "{want:?} missing from {stderr}");
    }
    assert!(!dir.join("shards").join("shard-0.tv").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// A shard left behind with TurboVec, resumed by a run that names the graph:
/// the kept setup is not this run's, so the run stops before sending a row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_shard_of_another_setup_stops_the_run() {
    let dir = scratch("resume-other-backend");
    write_fixture(&dir);
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let path = dir.join("shard-0.tv");
    let (addr, task) = harness::start_empty_node(shard_config(&analysis, 0, path)).await;
    let rows: Vec<usize> = (0..ROWS).collect();
    resume::left_behind(&addr, &rows, &rows[..90], 61).await;
    let mut args = vec![
        format!("--nodes={}", addr.trim_start_matches("http://")),
        format!("--embedding-model={}", super::MODEL),
        format!("--analysis-addr={analysis}"),
        "--resume".into(),
    ];
    args.extend(hnsw_args());
    let stderr = court_ingest_failure(&dir, &args);
    assert!(
        stderr
            .contains("reports embedded-turbovec with other settings; this run sets up hnsw, m 32"),
        "{stderr}"
    );
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!((health.bm25_docs, health.num_vectors), (90, 61));
    task.abort();
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
