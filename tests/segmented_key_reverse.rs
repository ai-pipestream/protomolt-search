//! Multi-segment equivalence and lifecycle tests for incremental `KeyReverse`
//! maintenance and `UnionDict::build` k-way sorted dictionary merging.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use pipestream_search::live_docs::LiveDocs;
use pipestream_search::postings::{AnalyzedDoc, Bm25Store, ColumnKind};
use pipestream_search::segmented::SegmentedShard;
use pipestream_search::segments::{SegmentCatalog, SegmentSource};

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

fn test_dir(tag: &str) -> PathBuf {
    let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "psearch-seg-key-rev-{tag}-{}-{id}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn map_tail() -> Bm25Store {
    Bm25Store::new()
        .with_columns(ColumnKind::Facet, &["f"])
        .with_columns(ColumnKind::MapFacet, &["mf", "mf_empty"])
        .with_columns(ColumnKind::MapNumeric, &["mn", "mn_empty"])
        .with_columns(ColumnKind::MapInteger, &["mi", "mi_empty"])
        .with_columns(ColumnKind::MapUnsignedInteger, &["mu", "mu_empty"])
}

fn empty_analyzed() -> AnalyzedDoc {
    AnalyzedDoc::body(Vec::new(), 0)
}

type MapEntry = (&'static str, &'static str, f64, i64, u64);
type RowSpec = (Option<&'static str>, &'static [MapEntry]);

fn apply_row_to_store(store: &mut Bm25Store, local: u32, (facet, entries): RowSpec) {
    if let Some(f) = facet {
        store.set_facet(0, local, f);
    }
    for &(key, mf_val, mn_val, mi_val, mu_val) in entries {
        store.set_map_facet(0, local, key, mf_val);
        store.set_map_numeric(0, local, key, mn_val);
        store.set_map_integer(0, local, key, mi_val).unwrap();
        store
            .set_map_unsigned_integer(0, local, key, mu_val)
            .unwrap();
    }
}

fn append_row(shard: &mut SegmentedShard, whole: &mut Bm25Store, row: RowSpec) {
    let doc = shard.next_doc_id();
    let local = doc - shard.tail_base();
    let text = format!("doc-{doc}");
    shard
        .add_document(doc, text.clone(), empty_analyzed(), None)
        .unwrap();
    apply_row_to_store(shard.tail_mut(), local, row);
    shard.sync_tail();

    whole.add_document(doc, text, empty_analyzed());
    apply_row_to_store(whole, doc, row);
}

fn publish_frozen(shard: &mut SegmentedShard, dir: &Path, seg_idx: usize, frozen: &Arc<Bm25Store>) {
    let (base, rows, _) = shard.frozen().unwrap();
    let bm25 = dir.join(format!("seg-{seg_idx}.bm25"));
    let live = dir.join(format!("seg-{seg_idx}.live"));
    frozen.save(&bm25).unwrap();
    LiveDocs::default().write(&live, u64::from(rows)).unwrap();
    let published = shard
        .catalog()
        .append(SegmentSource {
            multi_res_path: None,
            segment_id: &format!("seg-{seg_idx}"),
            generation: seg_idx as u64 + 1,
            base_label: u64::from(base),
            backend_kind: "",
            vector_path: None,
            exact_vector_path: None,
            bm25_path: &bm25,
            live_docs_path: &live,
            partition_column: None,
            parents_colocated: false,
        })
        .unwrap();
    shard.republish(published).unwrap();
}

const PROBE_KEYS: &[&str] = &[
    "",
    "00_tail2_only",
    "a_shared",
    "b_seg0_only",
    "c_frozen1_only",
    "d_seg0_and_tail",
    "m_seg1_and_seg2",
    "z_all_parts",
    "zz_tail_late",
    "λ_utf8",
    "never_present",
];

fn assert_facet_and_map_facet_match(shard: &SegmentedShard, whole: &Bm25Store, stage: &str) {
    let n = whole.next_doc_id();
    assert_eq!(shard.next_doc_id(), n, "{stage}");
    for doc in 0..n {
        let s_f = shard.facet_ord(0, doc).map(|o| shard.facet_value(0, o));
        let w_f = whole.facet_ord(0, doc).map(|o| whole.facet_value(0, o));
        assert_eq!(s_f, w_f, "{stage} facet doc {doc}");
    }
    for &key in PROBE_KEYS {
        let (s_k, w_k) = (
            shard.map_facet_key_ord(0, key),
            whole.map_facet_key_ord(0, key),
        );
        assert_eq!(s_k.is_some(), w_k.is_some(), "{stage} mf key {key:?}");
        if let (Some(sk), Some(wk)) = (s_k, w_k) {
            for doc in 0..n {
                let sv = shard
                    .map_facet_value_ord(0, sk, doc)
                    .map(|o| shard.map_facet_value(0, o));
                let wv = whole
                    .map_facet_value_ord(0, wk, doc)
                    .map(|o| whole.map_facet_value(0, o));
                assert_eq!(sv, wv, "{stage} mf key {key:?} doc {doc}");
            }
            assert_eq!(shard.map_facet_value_ord(0, sk, u32::MAX), None);
        }
    }
    assert_eq!(shard.map_facet_value_ord(0, u32::MAX, 0), None);
    assert!(shard.map_facet_keys(1).is_empty());
}

fn assert_numeric_and_integer_maps_match(shard: &SegmentedShard, whole: &Bm25Store, stage: &str) {
    let n = whole.next_doc_id();
    for &key in PROBE_KEYS {
        assert_numeric_key(shard, whole, key, n, stage);
        assert_signed_key(shard, whole, key, n, stage);
        assert_unsigned_key(shard, whole, key, n, stage);
    }
    assert_eq!(
        shard.map_numeric_key_min_max(0, u32::MAX),
        (f64::INFINITY, f64::NEG_INFINITY)
    );
    assert_eq!(shard.map_integer_key_min_max(0, u32::MAX), None);
    assert_eq!(shard.map_unsigned_integer_key_min_max(0, u32::MAX), None);
    assert!(shard.map_numeric_keys(1).is_empty());
    assert!(shard.map_integer_keys(1).is_empty());
    assert!(shard.map_unsigned_integer_keys(1).is_empty());
}

fn assert_numeric_key(shard: &SegmentedShard, whole: &Bm25Store, key: &str, n: u32, stage: &str) {
    let (s_k, w_k) = (
        shard.map_numeric_key_ord(0, key),
        whole.map_numeric_key_ord(0, key),
    );
    assert_eq!(s_k.is_some(), w_k.is_some(), "{stage} mn {key:?}");
    if let (Some(sk), Some(wk)) = (s_k, w_k) {
        assert_eq!(
            shard.map_numeric_key_min_max(0, sk),
            whole.map_numeric_key_min_max(0, wk)
        );
        for doc in 0..n {
            assert_eq!(
                shard.map_numeric_value(0, sk, doc),
                whole.map_numeric_value(0, wk, doc)
            );
        }
        assert_eq!(shard.map_numeric_value(0, sk, u32::MAX), None);
    }
}

fn assert_signed_key(shard: &SegmentedShard, whole: &Bm25Store, key: &str, n: u32, stage: &str) {
    let (s_k, w_k) = (
        shard.map_integer_key_ord(0, key),
        whole.map_integer_key_ord(0, key),
    );
    assert_eq!(s_k.is_some(), w_k.is_some(), "{stage} mi {key:?}");
    if let (Some(sk), Some(wk)) = (s_k, w_k) {
        assert_eq!(
            shard.map_integer_key_min_max(0, sk),
            whole.map_integer_key_min_max(0, wk)
        );
        for doc in 0..n {
            assert_eq!(
                shard.map_integer_value(0, sk, doc),
                whole.map_integer_value(0, wk, doc)
            );
        }
        assert_eq!(shard.map_integer_value(0, sk, u32::MAX), None);
    }
}

fn assert_unsigned_key(shard: &SegmentedShard, whole: &Bm25Store, key: &str, n: u32, stage: &str) {
    let s_k = shard.map_unsigned_integer_key_ord(0, key);
    let w_k = whole.map_unsigned_integer_key_ord(0, key);
    assert_eq!(s_k.is_some(), w_k.is_some(), "{stage} mu {key:?}");
    if let (Some(sk), Some(wk)) = (s_k, w_k) {
        assert_eq!(
            shard.map_unsigned_integer_key_min_max(0, sk),
            whole.map_unsigned_integer_key_min_max(0, wk)
        );
        for doc in 0..n {
            assert_eq!(
                shard.map_unsigned_integer_value(0, sk, doc),
                whole.map_unsigned_integer_value(0, wk, doc)
            );
        }
        assert_eq!(shard.map_unsigned_integer_value(0, sk, u32::MAX), None);
    }
}

fn assert_oracle(shard: &SegmentedShard, whole: &Bm25Store, stage: &str) {
    assert_facet_and_map_facet_match(shard, whole, stage);
    assert_numeric_and_integer_maps_match(shard, whole, stage);
}

fn assert_sealed_dictionaries_sorted(shard: &SegmentedShard) {
    assert!(shard.facet_dictionary_sorted(0));
    assert!(shard.map_facet_values_sorted(0));
    for slice in [
        shard.facet_dictionary(0),
        shard.map_facet_keys(0),
        shard.map_facet_values(0),
        shard.map_numeric_keys(0),
        shard.map_integer_keys(0),
        shard.map_unsigned_integer_keys(0),
    ] {
        assert!(slice.windows(2).all(|w| w[0] < w[1]), "unsorted: {slice:?}");
    }
}

const BATCH_0: &[RowSpec] = &[
    (
        Some("z_court"),
        &[
            ("z_all_parts", "v_z0", 10.5, -100, 100),
            ("b_seg0_only", "v_b0", -3.25, i64::MIN, u64::MAX),
            ("", "v_empty0", 0.0, 0, 0),
        ],
    ),
    (None, &[]),
    (
        Some("a_court"),
        &[
            ("a_shared", "v_a0", 42.0, 42, 42),
            ("d_seg0_and_tail", "v_d0", 1.0, -7, 7),
        ],
    ),
];

const BATCH_1: &[RowSpec] = &[
    (
        Some("m_court"),
        &[
            ("c_frozen1_only", "v_c1", 99.0, 999, 999),
            ("z_all_parts", "v_z1", -50.0, i64::MAX, 1),
        ],
    ),
    (
        Some("a_court"),
        &[
            ("m_seg1_and_seg2", "v_m1", 3.5, -5, 500),
            ("λ_utf8", "v_utf1", 2.25, 12, 12),
        ],
    ),
    (None, &[("", "v_empty1", -1.5, -1, 88)]),
];

const BATCH_2: &[RowSpec] = &[
    (
        Some("b_court"),
        &[
            ("00_tail2_only", "v_00", -999.5, -5000, 5000),
            ("d_seg0_and_tail", "v_d2", 88.0, 70, 70),
            ("z_all_parts", "v_z2", 4.0, 0, u64::MAX - 1),
        ],
    ),
    (
        Some("z_court"),
        &[
            ("m_seg1_and_seg2", "v_m2", 7.5, -50, 50),
            ("zz_tail_late", "v_zz", 123.0, 12345, 12345),
        ],
    ),
    (None, &[("a_shared", "v_a2", 10.0, 10, 10)]),
];

#[test]
fn map_columns_preserve_exact_values_across_sealed_frozen_and_tail_lifecycle() {
    let dir = test_dir("lifecycle");
    let root = dir.join("catalog");
    let mut shard = SegmentedShard::open(&root, map_tail()).unwrap();
    let mut whole = map_tail();
    assert_oracle(&shard, &whole, "empty");

    for &row in BATCH_0 {
        append_row(&mut shard, &mut whole, row);
        assert_oracle(&shard, &whole, "tail-0");
    }

    let frozen_0 = shard
        .freeze_tail(map_tail(), shard.tail().next_doc_id())
        .unwrap();
    assert_oracle(&shard, &whole, "frozen-0-empty-tail");

    for &row in BATCH_1 {
        append_row(&mut shard, &mut whole, row);
        assert_oracle(&shard, &whole, "frozen-0-plus-tail-1");
    }

    publish_frozen(&mut shard, &dir, 0, &frozen_0);
    assert_oracle(&shard, &whole, "seg-0-plus-tail-1");

    let frozen_1 = shard
        .freeze_tail(map_tail(), shard.tail().next_doc_id())
        .unwrap();
    assert_oracle(&shard, &whole, "seg-0-plus-frozen-1");
    for &row in BATCH_2 {
        append_row(&mut shard, &mut whole, row);
        assert_oracle(&shard, &whole, "seg-0-plus-frozen-1-plus-tail-2");
    }

    publish_frozen(&mut shard, &dir, 1, &frozen_1);
    assert_oracle(&shard, &whole, "seg-0-1-plus-tail-2");

    let frozen_2 = shard
        .freeze_tail(map_tail(), shard.tail().next_doc_id())
        .unwrap();
    publish_frozen(&mut shard, &dir, 2, &frozen_2);
    assert_eq!(shard.sealed_parts(), 3);
    assert_sealed_dictionaries_sorted(&shard);
    assert_oracle(&shard, &whole, "three-sealed-segments");

    drop(shard);
    let reopened = SegmentedShard::open(&root, map_tail()).unwrap();
    assert_sealed_dictionaries_sorted(&reopened);
    assert_oracle(&reopened, &whole, "reopened-three-segments");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn failed_republish_restores_frozen_and_tail_key_reverse_tables() {
    let dir = test_dir("rollback");
    let root = dir.join("catalog");
    let mut shard = SegmentedShard::open(&root, map_tail()).unwrap();
    let mut whole = map_tail();

    append_row(&mut shard, &mut whole, BATCH_0[0]);
    let frozen_0 = shard.freeze_tail(map_tail(), 1).unwrap();
    publish_frozen(&mut shard, &dir, 0, &frozen_0);

    append_row(&mut shard, &mut whole, BATCH_1[0]);
    let stale_snapshot = Arc::clone(shard.snapshot());
    let _frozen_1 = shard.freeze_tail(map_tail(), 1).unwrap();
    append_row(&mut shard, &mut whole, BATCH_2[0]);

    assert!(shard.republish(stale_snapshot).is_err());
    assert!(shard.frozen().is_some());
    assert_oracle(&shard, &whole, "after-rollback");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn legacy_first_seen_segment_merges_cleanly_with_sorted_segment() {
    let dir = test_dir("legacy-first-seen");
    let root = dir.join("catalog");
    let mut whole = map_tail();

    let mut seg0 = map_tail();
    for (local, &row) in BATCH_0.iter().enumerate() {
        seg0.add_document(local as u32, format!("doc-{local}"), empty_analyzed());
        apply_row_to_store(&mut seg0, local as u32, row);
        whole.add_document(local as u32, format!("doc-{local}"), empty_analyzed());
        apply_row_to_store(&mut whole, local as u32, row);
    }
    let (bm25_0, live_0) = (dir.join("legacy.bm25"), dir.join("legacy.live"));
    seg0.save_first_seen_dictionaries(&bm25_0).unwrap();
    LiveDocs::default().write(&live_0, 3).unwrap();

    let mut seg1 = map_tail();
    for (local, &row) in BATCH_1.iter().enumerate() {
        let global = 3 + local as u32;
        seg1.add_document(local as u32, format!("doc-{global}"), empty_analyzed());
        apply_row_to_store(&mut seg1, local as u32, row);
        whole.add_document(global, format!("doc-{global}"), empty_analyzed());
        apply_row_to_store(&mut whole, global, row);
    }
    let (bm25_1, live_1) = (dir.join("sorted.bm25"), dir.join("sorted.live"));
    seg1.save(&bm25_1).unwrap();
    LiveDocs::default().write(&live_1, 3).unwrap();

    let catalog = SegmentCatalog::open(&root).unwrap();
    for (idx, base, bm25, live) in [(0, 0, &bm25_0, &live_0), (1, 3, &bm25_1, &live_1)] {
        catalog
            .append(SegmentSource {
                multi_res_path: None,
                segment_id: &format!("seg-{idx}"),
                generation: idx + 1,
                base_label: base,
                backend_kind: "",
                vector_path: None,
                exact_vector_path: None,
                bm25_path: bm25,
                live_docs_path: live,
                partition_column: None,
                parents_colocated: false,
            })
            .unwrap();
    }
    let shard = SegmentedShard::open_catalog(catalog, map_tail()).unwrap();
    assert_sealed_dictionaries_sorted(&shard);
    assert_oracle(&shard, &whole, "legacy-plus-sorted");
    std::fs::remove_dir_all(dir).unwrap();
}
