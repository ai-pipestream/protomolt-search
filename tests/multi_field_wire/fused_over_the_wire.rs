//! Fused fields over shards, heap and resident, against one monolith.

use super::*;

/// The texts the fused runs ask for.
const FUSED_QUERIES: [&str; 5] = ["smith", "rust smith", "vector", "holdings rust", "nothing"];

/// Every fused query over the shards, each bit for bit the monolith's.
async fn heap_runs(
    distributed: &CoordinatorServiceImpl,
    monolithic: &CoordinatorServiceImpl,
) -> Vec<Vec<Bm25Hit>> {
    let mut runs = Vec::new();
    for text in FUSED_QUERIES {
        for k in [3u32, 6] {
            let got = distributed
                .fanout_bm25_fused(text, k, &query_fields(2.0), 0.0)
                .await
                .unwrap();
            let want = monolithic
                .fanout_bm25_fused(text, k, &query_fields(2.0), 0.0)
                .await
                .unwrap();
            assert_eq!(
                hit_signature(&got),
                hit_signature(&want),
                "heap shape, query {text:?} k={k}: distributed != monolithic"
            );
            runs.push(got);
        }
    }
    runs
}

async fn weights_choose_and_order_the_fused_fields(distributed: &CoordinatorServiceImpl) {
    // Muting = OMITTING the entry (0 means "default 1.0" on the wire,
    // like every other weight in the proto): a body-only query sees
    // just doc 2 ("smith writes about rust"); adding the name leg
    // brings the name-only matches in, and weight changes the order
    // with no reindex.
    let body_only = distributed
        .fanout_bm25_fused("smith", 6, &query_fields(1.0)[..1], 0.0)
        .await
        .unwrap();
    assert_eq!(body_only.len(), 1, "one body mentions smith: {body_only:?}");
    assert_eq!(body_only[0].doc_id, 2);
    let weighted = distributed
        .fanout_bm25_fused("smith", 6, &query_fields(2.0), 0.0)
        .await
        .unwrap();
    assert!(
        weighted.len() > body_only.len(),
        "name matches must join the fused list"
    );
    // At a heavy name weight the name-matching docs outrank the body
    // match; at a feather weight the body match leads.
    let heavy = distributed
        .fanout_bm25_fused("smith", 6, &query_fields(50.0), 0.0)
        .await
        .unwrap();
    assert_ne!(
        heavy[0].doc_id,
        distributed
            .fanout_bm25_fused("smith", 6, &query_fields(0.01), 0.0)
            .await
            .unwrap()[0]
            .doc_id,
        "weights must reorder the fused list"
    );
}

async fn a_fused_floor_seed_loses_nothing(distributed: &CoordinatorServiceImpl) {
    // The fused kth-best seeds a lossless re-query.
    let full = distributed
        .fanout_bm25_fused("rust smith", 6, &query_fields(2.0), 0.0)
        .await
        .unwrap();
    assert!(full.len() >= 2);
    let seed = pipestream_search::bm25::floor_seed(full.last().unwrap().score);
    let seeded = distributed
        .fanout_bm25_fused("rust smith", 6, &query_fields(2.0), seed)
        .await
        .unwrap();
    assert_eq!(
        hit_signature(&full),
        hit_signature(&seeded),
        "seeding at the fused kth-best must lose nothing"
    );
}

async fn a_shard_answers_term_stats_per_field(addr: &str) {
    // Per-field TermStats shares on shard 0: case_name df("smith") = 2
    // ("Smith v Jones", "Acme Corp v Rust Industries" has none — only
    // the first), body df("smith") = 1; an unknown field answers zeros.
    let mut c0 = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let stats = c0
        .term_stats(TermStatsRequest {
            terms: vec!["smith".into()],
            fields: vec![
                FieldTerms {
                    field: "case_name".into(),
                    terms: vec!["smith".into(), "jones".into()],
                },
                FieldTerms {
                    field: "docket".into(),
                    terms: vec!["smith".into()],
                },
            ],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stats.doc_frequencies, vec![1], "body df on shard 0");
    assert_eq!(stats.field_stats.len(), 2);
    assert_eq!(
        stats.field_stats[0].doc_frequencies,
        vec![1, 1],
        "case_name dfs on shard 0 (mock lowercases nothing; names are ingested verbatim)"
    );
    assert!(stats.field_stats[0].total_doc_length > 0);
    assert_eq!(
        stats.field_stats[1].doc_frequencies,
        vec![0],
        "unknown field answers zeros — that IS its share"
    );
    assert_eq!(stats.field_stats[1].total_doc_length, 0);
}

/// The corpus on shards flushed to `dir`, which then serve resident.
async fn persisted_shards(
    analysis: &str,
    dir: &std::path::Path,
) -> (
    Vec<String>,
    Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
) {
    // A second, PERSISTED cluster with the same corpus: after Flush the
    // shards go resident (v6 + impact surface, the fused PRUNED path)
    // and must reproduce the heap cluster's runs bit for bit — the wire
    // twin of pruned-equals-exhaustive.
    let mut r_addrs = Vec::new();
    let mut r_handles = Vec::new();
    for (i, docs) in CORPUS.iter().enumerate() {
        let (addr, handle) = start_empty_node(two_field_node(
            analysis,
            OFFSETS[i],
            Some(dir.join(format!("shard{i}.tv"))),
        ))
        .await;
        add_documents(&addr, docs).await;
        let mut c = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let flushed = c.flush(FlushRequest {}).await.unwrap().into_inner();
        assert!(flushed.written);
        r_addrs.push(addr);
        r_handles.push(handle);
    }
    (r_addrs, r_handles)
}

async fn resident_shards_repeat_the_heap_runs(
    analysis: &str,
    r_addrs: &[String],
    heap_runs: &[Vec<Bm25Hit>],
) {
    let resident = CoordinatorServiceImpl::new(r_addrs.to_vec())
        .with_bm25(Some(analysis.to_string()), Default::default())
        .with_bm25_stream(false);
    let resident_streamed = CoordinatorServiceImpl::new(r_addrs.to_vec())
        .with_bm25(Some(analysis.to_string()), Default::default())
        .with_bm25_stream(true);
    let mut i = 0;
    for text in FUSED_QUERIES {
        for k in [3u32, 6] {
            let got = resident
                .fanout_bm25_fused(text, k, &query_fields(2.0), 0.0)
                .await
                .unwrap();
            assert_eq!(
                hit_signature(&got),
                hit_signature(&heap_runs[i]),
                "resident (pruned) shape diverged from heap shape: {text:?} k={k}"
            );
            let streamed = resident_streamed
                .fanout_bm25_fused(text, k, &query_fields(2.0), 0.0)
                .await
                .unwrap();
            assert_eq!(
                hit_signature(&streamed),
                hit_signature(&got),
                "fused candidate stream diverged from unary: {text:?} k={k}"
            );
            i += 1;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fused_distributed_equals_monolithic_over_the_wire() {
    let (analysis, mock) = start_mock_analysis().await;
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("tvmfw_dist_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();

    // In-memory shards + monolith: the heap-store shape, whose fused
    // route takes the exhaustive fallback (no impact surface).
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for (i, docs) in CORPUS.iter().enumerate() {
        let (addr, handle) = start_empty_node(two_field_node(&analysis, OFFSETS[i], None)).await;
        add_documents(&addr, docs).await;
        addrs.push(addr);
        handles.push(handle);
    }
    let (mono_addr, mono) = start_empty_node(two_field_node(&analysis, 0, None)).await;
    let all: Vec<(&str, Option<&str>)> = CORPUS.concat();
    add_documents(&mono_addr, &all).await;
    let distributed = CoordinatorServiceImpl::new(addrs.clone())
        .with_bm25(Some(analysis.clone()), Default::default());
    let monolithic = CoordinatorServiceImpl::new(vec![mono_addr.clone()])
        .with_bm25(Some(analysis.clone()), Default::default());

    let heap_runs = heap_runs(&distributed, &monolithic).await;

    // Hits name their fields; a case-name term matched under
    // "case_name", body terms under "body".
    let smith_hits = &heap_runs[0];
    assert!(!smith_hits.is_empty());
    let named: Vec<&str> = smith_hits[0]
        .terms
        .iter()
        .map(|t| t.field.as_str())
        .collect();
    assert!(
        named.contains(&"case_name"),
        "top smith hit should match the name field, got {named:?}"
    );

    weights_choose_and_order_the_fused_fields(&distributed).await;
    a_fused_floor_seed_loses_nothing(&distributed).await;
    a_shard_answers_term_stats_per_field(&addrs[0]).await;

    let (r_addrs, r_handles) = persisted_shards(&analysis, &dir).await;
    resident_shards_repeat_the_heap_runs(&analysis, &r_addrs, &heap_runs).await;

    for h in handles.into_iter().chain(r_handles) {
        h.abort();
    }
    mono.abort();
    mock.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
