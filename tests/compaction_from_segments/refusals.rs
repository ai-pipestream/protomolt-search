//! What a compaction from segments refuses, and that a refusal leaves
//! nothing behind.

use super::*;

#[path = "embedding_record.rs"]
mod embedding_record;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_can_not_compact_from_segments_is_refused_by_name() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("refused-shards");
    // A catalog with no WAL and no sealed segments: refused by name.
    let bare_path = dir.join("bare.tv");
    bind_catalog(&bare_path);
    let (bare, bare_handle) = start_opened_node(config(bare_path.clone(), &analysis)).await;
    let status = compact(&bare, partition_request()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(
        status.message().contains("has no WAL") && status.message().contains("no sealed segments"),
        "{}",
        status.message()
    );

    // Sealed but never bound: refused by name.
    let unbound_path = dir.join("unbound.tv");
    let (unbound, unbound_handle) =
        start_opened_node(config(unbound_path.clone(), &analysis)).await;
    seed(&unbound, 200).await;
    let status = compact(&unbound, partition_request()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(
        status.message().contains("no generation binding"),
        "{}",
        status.message()
    );
    bare_handle.abort();
    unbound_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_unusable_partition_column_is_refused_by_name() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("refused-columns");
    let (_, addr, handle) = serve_fixture(&dir, "shard.tv", &analysis, 200).await;
    for (request, needle) in [
        (CompactShardRequest::default(), "needs partition_column"),
        (
            CompactShardRequest {
                partition_column: "score".into(),
                ..partition_request()
            },
            "is a double column",
        ),
        (
            CompactShardRequest {
                partition_column: "grp".into(),
                ..partition_request()
            },
            "is a facet column",
        ),
        (
            CompactShardRequest {
                partition_column: "missing".into(),
                ..partition_request()
            },
            "not a column of this shard",
        ),
        (
            CompactShardRequest {
                partition_column: "other".into(),
                ..partition_request()
            },
            "no document of this shard carries it",
        ),
    ] {
        let status = compact(&addr, request).await.unwrap_err();
        assert!(
            status.message().contains(needle),
            "refusal {:?} does not mention {needle:?}",
            status.message()
        );
    }
    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_build_knobs_belong_to_a_compaction_from_segments() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("refused-knobs");
    let (addr, handle) = start_empty_node(NodeConfig {
        wal: true,
        wal_buckets: 4,
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..config(dir.join("logged.tv"), &analysis)
    })
    .await;
    seed(&addr, 100).await;
    let status = compact(
        &addr,
        CompactShardRequest {
            build_threads: 2,
            ..partition_request()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(
        status
            .message()
            .contains("this shard compacts from its log"),
        "{}",
        status.message()
    );
    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dry_run_or_a_refusal_leaves_no_work_directory() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("refused-clean");
    let (index_path, addr, handle) = serve_fixture(&dir, "shard.tv", &analysis, 200).await;
    // This refusal comes past the cutoff seal, when the directory exists.
    let other = CompactShardRequest {
        partition_column: "other".into(),
        ..partition_request()
    };
    compact(&addr, other).await.unwrap_err();
    assert!(!pipestream_search::compaction::default_work_dir(&index_path).exists());

    // A dry run reports and writes nothing.
    let before = catalog_bytes(&index_path);
    let dry = compact(
        &addr,
        CompactShardRequest {
            dry_run: true,
            ..partition_request()
        },
    )
    .await
    .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.rows_before, 200);
    assert_eq!(dry.rows_after, 200);
    assert_eq!(dry.partition_column, "num");
    assert_eq!(
        catalog_bytes(&index_path),
        before,
        "a dry run writes nothing"
    );
    assert!(!pipestream_search::compaction::default_work_dir(&index_path).exists());

    // The build-memory budget refuses by name before any work.
    let status = compact(
        &addr,
        CompactShardRequest {
            build_memory: 1 << 20,
            ..partition_request()
        },
    )
    .await
    .unwrap_err();
    assert!(
        status.message().contains("build-memory budget"),
        "{}",
        status.message()
    );
    // The refusal removed its work directory; the next run needs no step.
    assert!(!pipestream_search::compaction::default_work_dir(&index_path).exists());

    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_an_interrupted_build_left_in_the_catalog_refuses_nothing() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("refused-leftovers");
    let (index_path, addr, handle) = serve_fixture(&dir, "shard.tv", &analysis, 200).await;
    let junk = segments_root(&index_path)
        .join("segments")
        .join("cmp-000099-0000");
    std::fs::create_dir_all(&junk).unwrap();
    std::fs::write(junk.join("junk"), b"torn").unwrap();
    let response = compact(&addr, partition_request()).await.unwrap();
    assert_eq!(response.rows_after, 200);
    assert!(!junk.exists());
    let health = client(&addr)
        .await
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(health.bm25_docs, 200);
    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_without_a_queue_or_over_its_memory_is_refused() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("refused-builds");
    let (index_path, _, handle) = serve_fixture(&dir, "shard.tv", &analysis, 200).await;
    let root = segments_root(&index_path);
    let set = SegmentCatalog::open(&root).unwrap().snapshot().clone();
    let overlay = LiveDocs::default();
    let work = dir.join("reshard-work");
    let err = reshard::compact_segments_partitioned(
        &set,
        &overlay,
        0,
        &work,
        PartitionSpec {
            column: "num",
            bound: BOUND as usize,
        },
        &SegmentCompactionOptions {
            build_queue: Some(0),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(err.contains("build queue 0"), "{err}");
    let err = reshard::compact_segments_partitioned(
        &set,
        &overlay,
        0,
        &work,
        PartitionSpec {
            column: "num",
            bound: BOUND as usize,
        },
        &SegmentCompactionOptions {
            build_threads: 4,
            build_memory: Some(200 * reshard::BUILD_BYTES_PER_ROW),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(err.contains("build threads"), "{err}");
    assert!(err.contains("MiB"), "{err}");
    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
