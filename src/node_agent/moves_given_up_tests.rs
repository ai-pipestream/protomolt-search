//! A lost node comes back with rows that its log does not give away: a document
//! without its vector, what came after that, and rows that are not back yet. The
//! node that has taken the shard over lacks them, so the old copy is not given up.

use std::sync::Arc;

use super::lead_tests::started_again;
use super::moves_open_row_tests::{add_a_document, client_at, with_an_open_row};
use super::moves_tests::{Move, Writes};
use super::split::retry_tests::add_rows;
use super::NodeAgent;
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::node::NodeServiceImpl;
use crate::pb::{DeleteDocumentsRequest, GetDocumentsRequest};

/// `a` is lost with a document that waits for its vector, and `c` takes over. The log
/// that `c` can read ends before that document, but `a` has said that it is saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_copy_with_an_open_row_is_not_given_up() {
    let it = with_an_open_row("lost-with-an-open-row").await;
    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "c");
    it.a.register().await.unwrap();
    it.empty_a().await;
    for _ in 0..2 {
        it.a.run_once().await.unwrap();
        let copies = it.plan().await.replicas;
        let mut old = copies.iter().filter(|copy| copy.node_id == "a");
        let is_closed = old.all(|copy| copy.closed_for != 0);
        assert!(is_closed, "it waits for a row that it does not take");
        let waits = it.c.run_once().await.unwrap_err();
        assert!(
            waits.contains("the old copy there is not given up"),
            "{waits}"
        );
    }
    assert_eq!(it.a.shard_ids(), ["s0"]);
    it.a.stop();
    it.ended();
}

/// A move that has come as far as the last rows, and `c` has all rows up to here.
async fn copied(tag: &str) -> Arc<Move> {
    let it = Move::begun(tag, Writes::AsRouted).await;
    for _ in 0..2 {
        it.write().await;
        it.c.run_once().await.unwrap();
    }
    it
}

/// `a` is back under `agent`, and `c`, which has taken the shard over, compares the two.
async fn compared(it: &Move, agent: &NodeAgent) {
    agent.register().await.unwrap();
    agent.report_all().await.unwrap();
    it.empty(agent).await;
    for _ in 0..2 {
        let _ = agent.run_once().await;
        let _ = it.c.run_once().await;
    }
    let _ = agent.run_once().await;
}

/// `a` is lost with a document that waits for its vector, and maybe with a delete
/// that came after that. Nobody can read either from its log. `c` has neither, so
/// `a` keeps its copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_primary_with_an_open_row_keeps_its_copy() {
    for deletes in [false, true] {
        let it = copied(&format!("lost-open-{deletes}")).await;
        add_a_document(&it, "open").await;
        if deletes {
            let request = DeleteDocumentsRequest {
                doc_ids: vec![3],
                ..Default::default()
            };
            let mut client = client_at(&it.old_addr).await;
            let deleted = client.delete_documents(request).await.unwrap();
            assert_eq!(deleted.into_inner().deleted, 1);
        }
        it.lose(&it.a).await;
        assert_eq!(it.primary().await, "c");
        compared(&it, &it.a).await;

        let request = GetDocumentsRequest {
            doc_ids: vec![3],
            ..Default::default()
        };
        let mut client = client_at(&it.c.shard_addr("s0").unwrap()).await;
        let third = client.get_documents(request).await.unwrap().into_inner();
        assert_eq!(third.documents.len(), 1, "`c` has not heard of the delete");
        assert_eq!(it.a.shard_ids(), ["s0"], "deletes: {deletes}");
        it.a.stop();
        it.ended();
    }
}

/// `a` starts again after it was lost. Its last stop kept a whole row in the log, and
/// that is still on its way back when `c` compares the two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_primary_with_rows_in_its_log_keeps_its_copy() {
    let it = copied("lost-kept").await;
    add_rows(&it.old_addr, &["last".into()]).await.unwrap();
    let node = it.a.served("s0").unwrap().node;
    let index_path = node.config().index_path.clone().unwrap();
    let full = |_: &NodeServiceImpl| Err("no space left".into());
    install_at(Point::FlushSynced, index_path.clone(), full);
    assert_eq!(node.flush_before_exit().await.kept, Ok(()));
    drop(node);
    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "c");
    let (goes_on, waits) = std::sync::mpsc::channel::<()>();
    install_at(Point::DocumentsBack, index_path, move |_| {
        let _ = waits.recv();
        Ok(())
    });
    let a = started_again(&it, &it.a).await;
    let rows_are_back = a.shards().get_mut("s0").unwrap().restoration.take();
    compared(&it, &a).await;
    let texts = it.texts_of_c().await;
    drop(goes_on);
    assert!(!texts.contains(&"document last".to_string()));
    assert_eq!(a.shard_ids(), ["s0"]);
    // Until they are, the node writes to the folder that is deleted here.
    rows_are_back.expect("a row in the log").await.unwrap();
    assert!(a.served("s0").unwrap().node.has_its_rows());
    a.stop();
    it.ended();
}
