//! Moved from `compaction_from_segments.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serial_and_parallel_walless_builds_are_byte_identical() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("identical");
    let (path_a, addr_a, handle_a) = serve_fixture(&dir, "a.tv", &analysis, 1_000).await;
    let (path_b, addr_b, handle_b) = serve_fixture(&dir, "b.tv", &analysis, 1_000).await;
    // Identical tombstones on both.
    for addr in [&addr_a, &addr_b] {
        client(addr)
            .await
            .delete_documents(DeleteDocumentsRequest {
                doc_ids: (0..1_000u64).step_by(7).collect(),
                expected_wal_generation: None,
            })
            .await
            .unwrap();
    }
    let serial = compact(
        &addr_a,
        CompactShardRequest {
            build_threads: 1,
            ..partition_request()
        },
    )
    .await
    .unwrap();
    let parallel = compact(
        &addr_b,
        CompactShardRequest {
            build_threads: 4,
            build_queue: 2,
            ..partition_request()
        },
    )
    .await
    .unwrap();
    assert_eq!(serial.rows_before, parallel.rows_before);
    assert_eq!(serial.tombstones_reclaimed, parallel.tombstones_reclaimed);
    let a = catalog_bytes(&path_a);
    let b = catalog_bytes(&path_b);
    assert_eq!(
        a.keys().collect::<Vec<_>>(),
        b.keys().collect::<Vec<_>>(),
        "the catalogs name the same files"
    );
    for (name, bytes) in &a {
        assert_eq!(bytes, &b[name], "file {name} differs between the builds");
    }
    handle_a.abort();
    handle_b.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
