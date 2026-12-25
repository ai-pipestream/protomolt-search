//! A relay sends its parent the leg rows one shard would, however many
//! shards stand below it.
//!
//! The coordinator cuts the legs it merges too, so its answers stay right
//! when a relay sends more. Only the rows the relay itself answers show it.

use super::*;
use pipestream_search::harness::{start_relay, TEST_MODEL};
use pipestream_search::pb::{RawLegHit, ShardLegsRequest, ShardLegsResponse, TermStatsRequest};

/// Every row of the vector leg, and every row that holds the term.
const VECTOR_ROWS: usize = N_DOCS;
const TERM_ROWS: usize = 8;

/// The raw legs of the shard or relay at `addr`, scored by its own
/// statistics, which are the same for the same documents.
async fn raw_legs(addr: &str, query: &[f32], k: usize, tie_complete: bool) -> ShardLegsResponse {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let terms = vec!["zebra".to_string()];
    let stats = client
        .term_stats(TermStatsRequest {
            terms: terms.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let request = ShardLegsRequest {
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        k: k as u32,
        vector: query.to_vec(),
        terms,
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.doc_frequencies,
        expected_stats_epoch: stats.stats_epoch,
        expected_stats_incarnation: stats.stats_incarnation,
        tie_complete,
        ..Default::default()
    };
    client.shard_legs(request).await.unwrap().into_inner()
}

fn rows(leg: &[RawLegHit]) -> Vec<(u64, u32)> {
    leg.iter()
        .map(|row| (row.doc_id, row.score.to_bits()))
        .collect()
}

/// `k` rows of a leg that holds `held`, and with `tie_complete` the rest of
/// the tie the last one is in, where every tie has `tied` rows.
fn cut(k: usize, held: usize, tied: usize, tie_complete: bool) -> usize {
    let end = if tie_complete {
        k.next_multiple_of(tied)
    } else {
        k
    };
    end.min(held)
}

/// Twelve documents on one shard and on three. Two vectors and two matching
/// texts in turns put the ties across the shards: six rows share a vector's
/// score and four a text's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_sends_the_leg_rows_of_one_shard() {
    let (analysis, mock) = start_mock_analysis().await;
    let distinct = unit_vectors(2, DIM, 0x5480_0001);
    let corpus = distinct.repeat(N_DOCS / 2);
    let texts: Vec<String> = (0..N_DOCS)
        .map(|doc| ["zebra zebra plains", "zebra on plains", "some other text"][doc % 3].into())
        .collect();
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let mut addrs = Vec::new();
    let mut tasks = Vec::new();
    for docs in (0..N_SHARDS)
        .map(|shard| shard * SHARD_DOCS..(shard + 1) * SHARD_DOCS)
        .chain(std::iter::once(0..N_DOCS))
    {
        let vectors = corpus[docs.start * DIM..docs.end * DIM].to_vec();
        let first = docs.start as u64;
        let (addr, task) =
            start_hybrid_shard(&analysis, first, &texts[docs], vectors, &shift, &scale).await;
        addrs.push(addr);
        tasks.push(task);
    }
    let one = addrs.pop().unwrap();
    let (flat, _flat, task) = start_relay(addrs.clone()).await;
    tasks.push(task);
    let (below, _below, task) = start_relay(addrs[..2].to_vec()).await;
    tasks.push(task);
    let (nested, _nested, task) = start_relay(vec![below, addrs[2].clone()]).await;
    tasks.push(task);

    let query = &distinct[..DIM];
    for tie_complete in [false, true] {
        for k in 1..=N_DOCS {
            let want = raw_legs(&one, query, k, tie_complete).await;
            let (vector, lexical) = (rows(&want.vector_hits), rows(&want.bm25_hits));
            assert_eq!(vector.len(), cut(k, VECTOR_ROWS, 6, tie_complete), "k {k}");
            assert_eq!(lexical.len(), cut(k, TERM_ROWS, 4, tie_complete), "k {k}");
            for (levels, relay) in [("one level", &flat), ("two levels", &nested)] {
                let got = raw_legs(relay, query, k, tie_complete).await;
                let case = format!("{levels}, k {k}, ties {tie_complete}");
                assert_eq!(rows(&got.vector_hits), vector, "vector leg, {case}");
                assert_eq!(rows(&got.bm25_hits), lexical, "lexical leg, {case}");
            }
        }
    }
    for task in tasks {
        task.abort();
    }
    mock.abort();
}
