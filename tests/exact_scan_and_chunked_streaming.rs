//! Single-pass chunked streaming scan parity, mask short-circuits, and
//! dense/monotonic exact-vector row presence and relay rescore checks.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use pipestream_search::{
    analyzer::{analyze_document_native, body_spec, NATIVE_ANALYSIS_BACKEND},
    boolean_bits::Bits,
    chunked::{chunked_topk, chunked_topk_batch, BatchQuery, ChunkHit, ChunkedScan},
    exact_vectors::{dot, ExactVectorStore},
    harness::{fit_calibration, seeded_index, serve_node, start_relay, unit_vectors},
    live_docs::LiveDocs,
    node::{segments_root, NodeConfig, NodeServiceImpl},
    pb::{node_service_client::NodeServiceClient, *},
    postings::Bm25Store,
    segmented_vectors::SegmentedProvider,
    segments::{SegmentCatalog, SegmentSource},
    vector::{
        Mask, PartCounts, VectorIndex, VectorSearchOptions, VectorStreamControl, EMBEDDED_TURBOVEC,
    },
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

#[path = "common/scratch.rs"]
mod scratch;
use scratch::{scratch_path, ScratchPath};

const DIM: usize = 64;

fn fresh_dir(tag: &str) -> ScratchPath {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let id = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = scratch_path(&format!("stream-exact-{tag}-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn bq<'a>(vector: &'a [f32], k: usize, keep_ties: bool, allow: Option<Mask<'a>>) -> BatchQuery<'a> {
    BatchQuery {
        vector,
        k,
        keep_ties,
        allow,
        enumerate_max_rows: None,
        controls: Default::default(),
        patience: None,
        floor_prune: None,
        prune_floor: None,
        opportunistic_hops: None,
    }
}

fn write_part_stage(
    stage: &Path,
    rows: usize,
    vectors: Option<&[f32]>,
    cal: (&[f32], &[f32]),
    deleted: &[usize],
) {
    std::fs::create_dir_all(stage).unwrap();
    let mut docs = Bm25Store::with_text_fields(&["body"]);
    let analyzed = analyze_document_native("alpha beta", Some(&body_spec())).unwrap();
    for row in 0..rows as u32 {
        docs.add_document(row, "alpha beta".into(), analyzed.clone());
    }
    docs.save(&stage.join("documents.bm25")).unwrap();
    let mut live = LiveDocs::default();
    for &slot in deleted {
        let _ = live.delete(slot);
    }
    live.write(&stage.join("live.bin"), rows as u64).unwrap();
    if let Some(slice) = vectors {
        let mut idx = seeded_index(DIM, 4, cal.0, cal.1);
        idx.add(slice, DIM).unwrap();
        idx.prepare().unwrap();
        idx.write(&stage.join("vector.index")).unwrap();
        ExactVectorStore::from_values(DIM, slice.to_vec())
            .unwrap()
            .write(&stage.join("vectors.f32"))
            .unwrap();
    }
}

fn build_seg(
    dir: &Path,
    parts: &[(usize, bool, &[usize])],
    tail: usize,
    corpus: &[f32],
    cal: (&[f32], &[f32]),
) -> (SegmentCatalog, VectorIndex) {
    let catalog = SegmentCatalog::open(segments_root(&dir.join("index"))).unwrap();
    let mut base = 0usize;
    for (idx, &(rows, has_vec, deleted)) in parts.iter().enumerate() {
        let stage = dir.join(format!("part-{idx}"));
        let slice = has_vec.then(|| &corpus[base * DIM..(base + rows) * DIM]);
        write_part_stage(&stage, rows, slice, cal, deleted);
        let (img, ex) = (stage.join("vector.index"), stage.join("vectors.f32"));
        let (bm25, live) = (stage.join("documents.bm25"), stage.join("live.bin"));
        catalog
            .append_recording(
                SegmentSource {
                    multi_res_path: None,
                    segment_id: &format!("seg-{idx}"),
                    generation: idx as u64 + 1,
                    base_label: base as u64,
                    backend_kind: if has_vec { EMBEDDED_TURBOVEC } else { "" },
                    vector_path: has_vec.then_some(img.as_path()),
                    exact_vector_path: has_vec.then_some(ex.as_path()),
                    bm25_path: &bm25,
                    live_docs_path: &live,
                    partition_column: None,
                    parents_colocated: false,
                },
                Some(&pipestream_search::harness::embedding(
                    pipestream_search::harness::TEST_MODEL,
                    DIM,
                )),
            )
            .unwrap();
        base += rows;
    }
    let mut seg =
        SegmentedProvider::open(catalog.snapshot(), seeded_index(DIM, 4, cal.0, cal.1)).unwrap();
    if tail > 0 {
        use pipestream_search::vector::VectorProvider;
        seg.add(&corpus[base * DIM..(base + tail) * DIM], DIM)
            .unwrap();
        seg.prepare().unwrap();
    }
    (catalog, VectorIndex::from_provider(seg))
}

fn hit_bits(hits: &[ChunkHit]) -> Vec<(u32, u32)> {
    hits.iter().map(|h| (h.slot, h.score.to_bits())).collect()
}

fn oracle(
    idx: &VectorIndex,
    q: &[f32],
    k: usize,
    ties: bool,
    allow: Option<&[bool]>,
) -> Vec<(u32, u32)> {
    let full = idx.search_unfiltered(q, idx.len());
    let mut hits: Vec<ChunkHit> = full
        .indices_for_query(0)
        .iter()
        .zip(full.scores_for_query(0))
        .filter(|&(&slot, _)| slot >= 0 && allow.is_none_or(|a| a[slot as usize]))
        .map(|(&s, &v)| ChunkHit {
            slot: s as u32,
            score: v,
        })
        .collect();
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.slot.cmp(&b.slot)));
    if hits.len() > k {
        let boundary = hits[k - 1].score;
        hits.truncate(if ties {
            hits.partition_point(|h| h.score >= boundary)
        } else {
            k
        });
    }
    hit_bits(&hits)
}

#[test]
fn single_and_multi_segment_scanned_batch_bitwise_and_tie_parity() {
    let dir = fresh_dir("segmented-batch");
    let total = 230;
    let mut corpus = unit_vectors(total, DIM, 0x4900_A11CE);
    let tied_q = unit_vectors(1, DIM, 0x4900_BEEF);
    for &slot in &[5usize, 69, 95, 130, 184, 210, 225] {
        corpus[slot * DIM..(slot + 1) * DIM].copy_from_slice(&tied_q);
    }
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let mut single = seeded_index(DIM, 4, &shift, &scale);
    single.add(&corpus, DIM).unwrap();
    single.prepare().unwrap();

    let parts: &[(usize, bool, &[usize])] = &[(70, true, &[]), (20, false, &[]), (95, true, &[])];
    let (_cat, segmented) = build_seg(&dir, parts, 45, &corpus, (&shift, &scale));
    let flags: Vec<bool> = (0..total)
        .map(|i| i % 5 == 0 || i == 95 || i == 210)
        .collect();
    let bits = Bits::from_bools(&flags);
    let q_other = unit_vectors(1, DIM, 0x4900_CAFE);

    for t in [&single, &segmented] {
        for cb in [1usize, 2, 5, 64] {
            let qs = [
                bq(&tied_q, 4, true, Some(Mask::All(total))),
                bq(&tied_q, 4, false, None),
                bq(&q_other, 7, false, Some(Mask::Bits(&bits))),
            ];
            let res = chunked_topk_batch(t, &qs, cb, &mut |_| None, &mut |_, _| true);
            assert_eq!(hit_bits(&res[0].hits), oracle(t, &tied_q, 4, true, None));
            assert!(
                res[0].hits.len() >= 7 && res[0].hits.windows(2).all(|w| w[0].slot < w[1].slot)
            );
            assert_eq!(hit_bits(&res[1].hits), oracle(t, &tied_q, 4, false, None));
            assert_eq!(
                hit_bits(&res[2].hits),
                oracle(t, &q_other, 7, false, Some(&flags))
            );
        }
    }
}

#[test]
fn rising_floor_prunes_candidates_without_changing_segmented_hits() {
    let dir = fresh_dir("rising-floor");
    let total = 512;
    let corpus = unit_vectors(total, DIM, 0x4900_F100);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let parts: &[(usize, bool, &[usize])] = &[(160, true, &[]), (32, false, &[]), (192, true, &[])];
    let (_cat, segmented) = build_seg(&dir, parts, 128, &corpus, (&shift, &scale));
    let query = unit_vectors(1, DIM, 0x4900_F101);
    let k = 8;
    let expected = oracle(&segmented, &query, k, false, None);
    let true_kth = f32::from_bits(expected[k - 1].1);

    let scan = ChunkedScan {
        index: &segmented,
        query: &query,
        k,
        chunk_blocks: 1,
        allow: Some(Mask::All(total)),
    };
    let (base_hits, base_stats) = chunked_topk(scan, false, &mut || None, &mut |_| true);
    assert_eq!(hit_bits(&base_hits), expected);

    let (mut poll, steps) = (0usize, [None, Some(true_kth - 0.15)]);
    let mut rising = || {
        poll += 1;
        steps.get(poll - 1).copied().unwrap_or(Some(true_kth))
    };
    let (floored_hits, floored_stats) = chunked_topk(scan, false, &mut rising, &mut |_| true);
    assert_eq!(hit_bits(&floored_hits), expected);
    assert!(floored_stats.floor_updates_applied > 0);
    assert!(floored_stats.candidates_collected < base_stats.candidates_collected);
}

#[test]
fn embedded_turbovec_short_circuits_empty_and_all_masks() {
    let empty_idx = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, 4).unwrap();
    let query = unit_vectors(1, DIM, 0x4900_E001);
    let empty_res = empty_idx
        .try_search(&query, 5, VectorSearchOptions::new())
        .unwrap();
    assert_eq!(empty_res.parts, PartCounts::default());
    assert!(empty_res.scores.is_empty());

    let mut idx = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, 4).unwrap();
    idx.add(&unit_vectors(128, DIM, 0x4900_E002), DIM).unwrap();
    idx.prepare().unwrap();

    let none_bits = Bits::empty(128);
    let mut opts = VectorSearchOptions::new().with_bits(&none_bits);
    let skipped = idx.try_search(&query, 5, opts).unwrap();
    assert_eq!((skipped.parts.total, skipped.parts.skipped), (1, 1));
    let stream_skipped = idx
        .try_search_streaming_chunked_controlled(
            &query,
            opts,
            64,
            |_| panic!("all-masked stream must emit no batches"),
            || VectorStreamControl::Continue,
        )
        .unwrap();
    assert_eq!(
        (stream_skipped.units_scanned, stream_skipped.parts.skipped),
        (0, 1)
    );

    opts.allow = Some(Mask::All(256));
    let all_res = idx.try_search(&query, 5, opts).unwrap();
    let unmasked = idx.search_unfiltered(&query, 5);
    assert_eq!(all_res.slots, unmasked.slots);
    let to_u32 = |v: &[f32]| v.iter().map(|s| s.to_bits()).collect::<Vec<_>>();
    assert_eq!(to_u32(&all_res.scores), to_u32(&unmasked.scores));
    assert_eq!(all_res.parts.scanned, 1);
}

#[test]
fn exact_vector_store_is_dense_and_first_missing_sorted_all_variants() {
    let dir = fresh_dir("exact-variants");
    let values = unit_vectors(12, DIM, 0x4900_EA01);
    let cal = fit_calibration(DIM, 4, &values);

    let building = ExactVectorStore::from_values(DIM, values[..10 * DIM].to_vec()).unwrap();
    assert!(building.is_dense());
    assert_eq!(building.first_missing_sorted(&[]), None);
    assert_eq!(building.first_missing_sorted(&[0, 0, 4, 9, 9]), None);
    assert_eq!(building.first_missing_sorted(&[0, 9, 10, 14]), Some(10));

    let spill_target = dir.join("spilled.f32");
    let mut spilled = ExactVectorStore::spilling(&spill_target, Some(DIM)).unwrap();
    spilled.append(&values[..10 * DIM], DIM).unwrap();
    assert!(spilled.is_dense() && spilled.first_missing_sorted(&[1, 5, 9]).is_none());
    assert_eq!(spilled.first_missing_sorted(&[1, 10]), Some(10));

    let mapped = spilled.write(&spill_target).unwrap();
    assert!(mapped.is_dense() && mapped.first_missing_sorted(&[0, 9]).is_none());
    assert_eq!(mapped.first_missing_sorted(&[0, 11]), Some(11));

    let mut appended = ExactVectorStore::open(&spill_target).unwrap();
    appended.append(&values[10 * DIM..12 * DIM], DIM).unwrap();
    assert!(appended.is_dense() && appended.first_missing_sorted(&[0, 9, 10, 11]).is_none());
    assert_eq!(appended.first_missing_sorted(&[0, 11, 12]), Some(12));

    let cal_ref = (&cal.0[..], &cal.1[..]);
    let dense_parts: &[(usize, bool, &[usize])] = &[(4, true, &[]), (6, true, &[])];
    let (d_cat, _) = build_seg(&dir.join("dense-seg"), dense_parts, 0, &values, cal_ref);
    let dense_seg = ExactVectorStore::from_segments(&d_cat.snapshot(), DIM).unwrap();
    assert!(dense_seg.is_dense() && dense_seg.first_missing_sorted(&[0, 3, 4, 9]).is_none());
    assert_eq!(dense_seg.first_missing_sorted(&[0, 9, 10]), Some(10));

    let sp: &[(usize, bool, &[usize])] = &[(3, true, &[]), (3, false, &[]), (4, true, &[])];
    let (s_cat, _) = build_seg(&dir.join("sparse-seg"), sp, 0, &values, cal_ref);
    let mut sparse_seg = ExactVectorStore::from_segments(&s_cat.snapshot(), DIM).unwrap();
    assert!(!sparse_seg.is_dense() && sparse_seg.first_missing_sorted(&[0, 2, 6, 6, 9]).is_none());
    assert_eq!(sparse_seg.first_missing_sorted(&[0, 2, 3, 8]), Some(3));
    assert_eq!(sparse_seg.first_missing_sorted(&[1, 5, 7]), Some(5));
    sparse_seg.append(&values[10 * DIM..12 * DIM], DIM).unwrap();
    assert!(!sparse_seg.is_dense());
    assert_eq!(sparse_seg.first_missing_sorted(&[0, 2, 6, 9, 10, 11]), None);
    assert_eq!(sparse_seg.first_missing_sorted(&[0, 4, 10]), Some(4));
    assert_eq!(sparse_seg.first_missing_sorted(&[6, 11, 12]), Some(12));
}

async fn open_node(
    dir: &Path,
    offset: u64,
    parts: &[(usize, bool, &[usize])],
    corpus: &[f32],
    cal: (&[f32], &[f32]),
) -> (String, JoinHandle<Result<(), tonic::transport::Error>>) {
    let _ = build_seg(dir, parts, 0, corpus, cal);
    let cfg = NodeConfig {
        index_path: Some(dir.join("index")),
        slot_offset: offset,
        wal: false,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    };
    serve_node(NodeServiceImpl::open(cfg, None).unwrap()).await
}

async fn rescore_bits(
    client: &mut NodeServiceClient<Channel>,
    query: &[f32],
    ids: Vec<u64>,
) -> (Vec<(u64, u32)>, u64) {
    let req = ExactVectorRescoreRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: query.to_vec(),
        candidate_ids: ids,
        ..Default::default()
    };
    let r = client.exact_vector_rescore(req).await.unwrap().into_inner();
    (
        r.hits
            .iter()
            .map(|h| (h.doc_id, h.score.to_bits()))
            .collect(),
        r.logical_bytes,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_and_relay_exact_rescore_sorted_unsorted_duplicates_and_gaps() {
    let dir = fresh_dir("relay-rescore");
    let corpus = unit_vectors(20, DIM, 0x4900_D157);
    let cal = fit_calibration(DIM, 4, &corpus);
    let cal_ref = (&cal.0[..], &cal.1[..]);
    let query = unit_vectors(1, DIM, 0x4900_C001);

    let p0: &[(usize, bool, &[usize])] = &[(4, true, &[2]), (6, true, &[])];
    let p1: &[(usize, bool, &[usize])] = &[(3, true, &[]), (3, false, &[]), (4, true, &[1])];
    let (addr0, h0) = open_node(&dir.join("c0"), 100, p0, &corpus[..10 * DIM], cal_ref).await;
    let (addr1, h1) = open_node(&dir.join("c1"), 110, p1, &corpus[10 * DIM..], cal_ref).await;

    let exp = |id: u64| {
        let i = (id - 100) as usize;
        (id, dot(&corpus[i * DIM..(i + 1) * DIM], &query).to_bits())
    };
    let mut c1 = NodeServiceClient::connect(addr1.clone()).await.unwrap();
    let sorted = vec![5, 99, 110, 110, 112, 114, 116, 116, 117, 119, 250, u64::MAX];
    let (got_sorted, _) = rescore_bits(&mut c1, &query, sorted).await;
    assert_eq!(got_sorted, vec![exp(110), exp(112), exp(116), exp(119)]);
    let unsorted_c1 = vec![250, 119, 114, 110, 119, 117, 112, 5, 116];
    let (got_unsorted, _) = rescore_bits(&mut c1, &query, unsorted_c1).await;
    assert_eq!(got_unsorted, vec![exp(119), exp(110), exp(112), exp(116)]);

    assert_sparse_exact_fp32_scan(&mut c1, &query).await;

    let (relay_addr, _relay, relay_h) = start_relay(vec![addr0, addr1]).await;
    let mut rc = NodeServiceClient::connect(relay_addr).await.unwrap();
    let ids = vec![119, 50, 105, 119, 114, 102, 110, 100, 105, 117, 116, 999];
    let (got_relay, bytes) = rescore_bits(&mut rc, &query, ids).await;
    assert_eq!(
        got_relay,
        vec![exp(119), exp(105), exp(110), exp(100), exp(116)]
    );
    assert_eq!(bytes, (5 * DIM * 4) as u64);

    relay_h.abort();
    h0.abort();
    h1.abort();
}

async fn assert_sparse_exact_fp32_scan(client: &mut NodeServiceClient<Channel>, query: &[f32]) {
    let (tx, rx) = mpsc::channel(4);
    tx.send(SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(StartShardSearch {
            vector_field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            request_id: "exact-scan-sparse".into(),
            k: 3,
            vector: query.to_vec(),
            exact_fp32_scan: true,
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    drop(tx);
    let mut stream = client
        .search_shard(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    let done = loop {
        let msg = stream
            .message()
            .await
            .unwrap()
            .expect("stream closed before Done");
        if let Some(search_shard_response::Payload::Done(done)) = msg.payload {
            break done;
        }
    };
    assert_eq!(done.hits.len(), 3);
    assert_eq!(done.stats.unwrap().fp32_rows_scored, 6);
}
