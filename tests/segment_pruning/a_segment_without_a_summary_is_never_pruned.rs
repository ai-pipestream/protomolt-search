//! Moved from `segment_pruning.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segment_without_a_summary_is_never_pruned() {
    let dir = tempdir("stripped");
    let (addr, handle) = start(&dir, true).await;
    load_shard(&addr).await;
    handle.abort();
    // Strip the summary from the middle segment in the set manifest and
    // its own file, as a segment sealed before summaries existed reads.
    let root = segments_root(&dir.join("prune.tv"));
    let manifest_path = root.join("segments.json");
    let mut manifest: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&manifest_path).unwrap()).unwrap();
    let segments = manifest["segments"].as_array_mut().unwrap();
    assert_eq!(segments.len() as u32, SEALED);
    let stripped_id = segments[1]["segment_id"].as_str().unwrap().to_string();
    segments[1].as_object_mut().unwrap().remove("summary");
    std::fs::write(
        &manifest_path,
        serde_json::to_string_pretty(&manifest).unwrap(),
    )
    .unwrap();
    let meta_path = root.join(&stripped_id).join("segment.json");
    if meta_path.exists() {
        let mut meta: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap()).unwrap();
        meta.as_object_mut().unwrap().remove("summary");
        std::fs::write(&meta_path, serde_json::to_string_pretty(&meta).unwrap()).unwrap();
    }

    let (addr, handle) = reopen(&dir, true).await;
    let c = coordinator(&addr);
    // year >= 2002 rules out 2000 and 2001; the 2001 segment has no
    // summary now, so only 2000 is skipped.
    let response = query(&c, and(vec![cel("f", "year >= 2002"), dense("v")])).await;
    assert_eq!(counts(&response), (SEALED, 1));
    assert_eq!(response.hits.len(), PER_YEAR + 1);
    let response = query(&c, and(vec![cel("f", "year < 1990"), dense("v")])).await;
    assert_eq!(counts(&response), (SEALED, 3));
    assert!(response.hits.is_empty());
    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
