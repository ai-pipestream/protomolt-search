//! The floors a coordinator sends to a shard that scans by words.

use super::lexical_round_tests::certified;
use super::*;
use crate::bm25_start::Bm25Start;
use crate::node::{write_shard, Bm25Shard, NodeServiceImpl};
use crate::pb::node_service_server::NodeService;
use crate::postings::{AnalyzedDoc, Bm25Store};

const ROWS: u32 = 1_000;

/// A node with `ROWS` documents of one word, and a query for all of them.
async fn node_and_query() -> (Arc<NodeServiceImpl>, Bm25Start) {
    let mut store = Bm25Store::new();
    for row in 0..ROWS {
        let terms = vec![("rust".to_string(), 1, Vec::new())];
        store.add_document(row, "rust".into(), AnalyzedDoc::body(terms, 1));
    }
    let node = NodeServiceImpl::new(None, Default::default());
    let node = node.with_bm25(Some(Bm25Shard::Building(store)));
    let ask = crate::pb::TermStatsRequest {
        terms: vec!["rust".into()],
        ..Default::default()
    };
    let stats = NodeService::term_stats(&node, Request::new(ask)).await;
    let stats = stats.unwrap().into_inner();
    let query = Bm25QueryRequest {
        terms: vec!["rust".into()],
        k: ROWS,
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.doc_frequencies,
        expected_stats_epoch: stats.stats_epoch,
        expected_stats_incarnation: stats.stats_incarnation,
        ..Default::default()
    };
    (Arc::new(node), Bm25Start::Query(query))
}

/// A node opens its response only with the first message of the scan. A raise
/// of the other shards goes out before that, so the scan prunes by it from
/// its start: here none of its rows is worth sending.
#[tokio::test]
async fn a_raise_reaches_a_scan_whose_response_has_not_opened() {
    let (node, start) = node_and_query().await;
    let (let_go, held) = std::sync::mpsc::channel::<()>();
    let (holding, holds) = tokio::sync::oneshot::channel();
    let holder = Arc::clone(&node);
    let holder = std::thread::spawn(move || {
        let _shard = write_shard(&holder.state);
        holding.send(()).unwrap();
        let _ = held.recv();
    });
    holds.await.unwrap();

    let (floor_tx, floor_rx) = watch::channel(f32::NEG_INFINITY);
    let floor_tx = Arc::new(floor_tx);
    let heap = certified(&[]).unwrap();
    let link = crate::link::NodeLink::local(node);
    let k = ROWS as usize;
    let (raises, rows) = (Arc::clone(&floor_tx), Arc::clone(&heap));
    let run = stream_bm25_shard(0, k, link, start, raises, floor_rx, rows);
    let run = tokio::spawn(run);
    // Everything but the scan runs on this one thread, in turn: this lets the
    // call go out, and then the raise.
    let settle = || async {
        for _ in 0..1_000 {
            tokio::task::yield_now().await;
        }
    };
    settle().await;
    floor_tx.send_replace(1e6);
    settle().await;
    assert!(!run.is_finished(), "the scan waits for its shard");
    let_go.send(()).unwrap();
    holder.join().unwrap();

    run.await.unwrap().unwrap();
    let sent = heap.lock().unwrap().heap.len();
    assert_eq!(sent, 0, "the scan did not know of the raise");
}
