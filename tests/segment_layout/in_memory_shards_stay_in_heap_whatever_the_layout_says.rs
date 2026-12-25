//! Moved from `segment_layout.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_memory_shards_stay_in_heap_whatever_the_layout_says() {
    // A shard without an index path has no catalog to seal into: it
    // stays the heap store it always was.
    let (addr, handle) = start_empty_node(config(None)).await;
    assert_eq!(ingest_courts(&addr, BATCHES[0]).await, 3);
    assert!(!flush(&addr).await, "nothing persists without a path");
    let c = coordinator(&addr);
    assert_eq!(bm25(&c, probes()[0].clone()).await.hits.len(), 3);
    handle.abort();
}
