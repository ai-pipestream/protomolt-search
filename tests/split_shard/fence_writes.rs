//! During the cutover of a split, once the source is fenced, every write
//! call sent to the source is refused like an ingest stream: the live
//! tail has run for the last time, so a write the source took would
//! never reach a child. Search, now served by the children, still shows
//! every row as it was.

use super::collections::split_ready;
use super::*;

use pipestream_search::pb::ExportSnapshotRequest;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_write_is_refused_once_the_source_is_fenced() {
    let root = tempdir("split-fence-writes");
    let data_dir = root.join("a-data");
    let dir = root.join("c0");
    std::fs::create_dir_all(&dir).unwrap();
    let ready = split_ready(&dir, &data_dir, "").await;
    let want = signature(&ready.coordinator).await;
    // A snapshot an install would bring back.
    let image = dir.join("image");
    client(&ready.addr)
        .await
        .export_snapshot(ExportSnapshotRequest {
            directory: image.display().to_string(),
        })
        .await
        .unwrap();
    let results = Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let (addr, results) = (ready.addr.clone(), Arc::clone(&results));
        ready.agent.set_before_complete(Some(Arc::new(move || {
            let (addr, results, image) = (addr.clone(), Arc::clone(&results), image.clone());
            Box::pin(async move {
                let mut c = client(&addr).await;
                let sent = write_calls::send_every_write(&mut c, &image, DIM).await;
                *results.lock().unwrap() = sent;
            })
        })));
    }
    ready.agent.run_once().await.unwrap();
    ready.agent.set_before_complete(None);
    let completed = ready
        .agent
        .stats()
        .splits_completed
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(completed, 1);
    let sent = std::mem::take(&mut *results.lock().unwrap());
    write_calls::assert_all_fenced(sent, "s0-0");
    let health = client(&ready.addr)
        .await
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        health.deleted_docs, 0,
        "the source took a write: {health:?}"
    );
    assert_eq!(
        health.bm25_docs, DOCS as u64,
        "the source took a write: {health:?}"
    );
    assert_eq!(signature(&ready.coordinator).await, want, "search moved");
    ready.agent.stop();
}
