//! During the cutover of a split, after the source is fenced, a delete
//! or a replacement sent to the source is refused like an ingest stream:
//! the live tail has run for the last time, so a write the source took
//! would never reach a child, and the document would stay in search.

use super::collections::split_ready;
use super::*;

use pipestream_search::pb::{CommitReplacementsRequest, DeleteDocumentsRequest, Replacement};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deletes_and_replacements_are_refused_once_the_source_is_fenced() {
    let root = tempdir("split-fence-writes");
    let data_dir = root.join("a-data");
    let dir = root.join("c0");
    std::fs::create_dir_all(&dir).unwrap();
    let ready = split_ready(&dir, &data_dir, "").await;
    let want = signature(&ready.coordinator).await;
    let refusals = Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let (addr, refusals) = (ready.addr.clone(), Arc::clone(&refusals));
        ready.agent.set_before_complete(Some(Arc::new(move || {
            let (addr, refusals) = (addr.clone(), Arc::clone(&refusals));
            Box::pin(async move {
                let mut c = client(&addr).await;
                let delete = c
                    .delete_documents(DeleteDocumentsRequest {
                        doc_ids: vec![0],
                        expected_wal_generation: None,
                    })
                    .await
                    .map(drop);
                let replace = c
                    .commit_replacements(CommitReplacementsRequest {
                        replacements: vec![Replacement {
                            old_doc_id: 1,
                            new_doc_id: 2,
                        }],
                        expected_wal_generation: None,
                    })
                    .await
                    .map(drop);
                let mut taken = refusals.lock().unwrap();
                taken.push(("DeleteDocuments", delete));
                taken.push(("CommitReplacements", replace));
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
    let taken = std::mem::take(&mut *refusals.lock().unwrap());
    assert_eq!(taken.len(), 2, "the hook ran");
    for (call, result) in taken {
        let error = result.expect_err(call);
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{call}: {error:?}"
        );
        assert!(error.message().contains("fenced"), "{call}: {error:?}");
        assert!(error.message().contains("s0-0"), "{call}: {error:?}");
    }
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
    assert_eq!(signature(&ready.coordinator).await, want);
    ready.agent.stop();
}
