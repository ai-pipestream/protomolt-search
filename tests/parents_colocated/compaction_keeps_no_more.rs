//! A compaction sees one shard, so it never turns a lost proof back on.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_never_restores_a_proof_the_catalog_lost() {
    let dir = tempdir("no-upgrade");
    let path = dir.join("shard.tv");
    let (addr, handle) = common::start_empty_node(config(&path)).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    ingest_corpus(&mut client, true).await;
    let raw = append(
        &mut client,
        "raw chunk court".into(),
        Some(parent_id(0)),
        None,
    )
    .await;
    client.flush(FlushRequest {}).await.unwrap();
    assert!(!catalog(&path).parents_colocated());

    // With the raw chunk deleted, every row the rebuild replays is keyed
    // or unparented: the rows alone would prove colocation again. Only
    // the catalog remembers that a segment lost the proof, and one
    // shard's rows cannot tell why it did.
    client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![raw],
            expected_wal_generation: None,
        })
        .await
        .unwrap();
    let compacted = client
        .compact_shard(CompactShardRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(compacted.tombstones_reclaimed, 1);
    let set = catalog(&path);
    assert_eq!(parents_of(&set).len() as u64, LONE_ROWS + PARENTS * CHUNKS);
    assert!(
        !set.parents_colocated(),
        "a rebuild of one shard cannot restore the proof"
    );
    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
