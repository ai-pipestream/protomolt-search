//! Moved from `snapshot_repository.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_foreign_scoring_fingerprint_refuses_by_name() {
    let dir = tempdir("foreign");
    let (source, source_handle, _) = source_shard(&dir).await;
    let repo_dir = dir.join("repo");
    let export = export_snapshot(&source, &repo_dir).await.unwrap();
    let manifest = manifest_of(&export);
    // A shard seeded with ANOTHER calibration scores in another space.
    let (target, target_handle) = start_empty_node(config(dir.join("target.tv"))).await;
    let other = unit_vectors(2_000, DIM, 0xBAD5_EED0);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &other);
    client(&target)
        .await
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, BIT_WIDTH, &shift, &scale,
        ))
        .await
        .unwrap();
    let serving = health(&target).await.scoring_fingerprint;
    assert_ne!(serving, manifest.scoring_fingerprint);
    for source in [
        Source::Directory(repo_dir.display().to_string()),
        Source::PeerAddr(source.clone()),
    ] {
        let error = install(&target, source, "").await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert!(
            error.message().contains(&manifest.scoring_fingerprint)
                && error.message().contains(&serving)
                && error.message().contains("same provider state"),
            "{}",
            error.message()
        );
    }
    assert_eq!(health(&target).await.num_vectors, 0);
    target_handle.abort();
    source_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
