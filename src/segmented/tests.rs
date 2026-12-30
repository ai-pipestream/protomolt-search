//! Unit tests for incremental `KeyReverse` maintenance and `UnionDict::build`.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::live_docs::LiveDocs;
use crate::postings::{AnalyzedDoc, ColumnKind};
use crate::segments::SegmentSource;

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("psearch-seg-unit-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn schema_tail() -> Bm25Store {
    Bm25Store::new()
        .with_columns(ColumnKind::MapFacet, &["mf"])
        .with_columns(ColumnKind::MapNumeric, &["mn"])
        .with_columns(ColumnKind::MapInteger, &["mi"])
        .with_columns(ColumnKind::MapUnsignedInteger, &["mu"])
}

fn empty_doc() -> AnalyzedDoc {
    AnalyzedDoc::body(Vec::new(), 0)
}

fn add_keyed_row(shard: &mut SegmentedShard, key: &str, seed: i64) {
    let doc = shard.next_doc_id();
    let local = doc - shard.tail_base();
    shard
        .add_document(doc, format!("row-{doc}"), empty_doc(), None)
        .unwrap();
    let val = format!("v-{key}-{seed}");
    shard.tail_mut().set_map_facet(0, local, key, &val);
    shard
        .tail_mut()
        .set_map_numeric(0, local, key, seed as f64 * 1.5);
    shard
        .tail_mut()
        .set_map_integer(0, local, key, seed)
        .unwrap();
    shard
        .tail_mut()
        .set_map_unsigned_integer(0, local, key, seed.unsigned_abs())
        .unwrap();
    shard.sync_tail();
}

fn seal_current_tail(shard: &mut SegmentedShard, dir: &Path, seg_idx: usize) {
    let rows = shard.tail().next_doc_id();
    let frozen = shard.freeze_tail(schema_tail(), rows).unwrap();
    let base = shard.frozen().unwrap().0;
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

/// Snapshot `(ptr, capacity, len)` for one `per_part[slot]` across all four
/// map-key reverse tables on `shard`.
fn reverse_slot_layout(shard: &SegmentedShard, slot: usize) -> [(usize, usize, usize); 4] {
    let snap = |rev: &KeyReverse| {
        let v = &rev.per_part[slot];
        (v.as_ptr() as usize, v.capacity(), v.len())
    };
    [
        snap(&shard.map_key_reverse[0]),
        snap(&shard.map_numeric_key_reverse[0]),
        snap(&shard.map_integer_key_reverse[0]),
        snap(&shard.map_unsigned_integer_key_reverse[0]),
    ]
}

#[test]
fn key_reverse_preserves_pointers_and_capacities_across_sync_and_freeze() {
    let dir = temp_dir("ptr-stability");
    let mut shard = SegmentedShard::open(dir.join("catalog"), schema_tail()).unwrap();
    for (i, key) in ["a", "c", "e"].iter().enumerate() {
        add_keyed_row(&mut shard, key, i as i64 + 1);
    }
    seal_current_tail(&mut shard, &dir, 0);
    for (i, key) in ["b", "c", "d"].iter().enumerate() {
        add_keyed_row(&mut shard, key, i as i64 + 10);
    }
    seal_current_tail(&mut shard, &dir, 1);

    let sealed_0 = reverse_slot_layout(&shard, 0);
    let sealed_1 = reverse_slot_layout(&shard, 1);
    for (_, cap, len) in sealed_0.into_iter().chain(sealed_1) {
        assert_eq!(len, 5);
        assert!(cap >= 5);
    }
    for (_, cap, len) in reverse_slot_layout(&shard, 2)
        .into_iter()
        .chain(reverse_slot_layout(&shard, 3))
    {
        assert_eq!((cap, len), (0, 0));
    }

    // Document with zero map entries performs zero allocations on the tail slot.
    let doc = shard.next_doc_id();
    shard
        .add_document(doc, "plain".into(), empty_doc(), None)
        .unwrap();
    assert_eq!(reverse_slot_layout(&shard, 0), sealed_0);
    assert_eq!(reverse_slot_layout(&shard, 1), sealed_1);
    for (_, cap, len) in reverse_slot_layout(&shard, 3) {
        assert_eq!((cap, len), (0, 0));
    }

    // First known key in the tail allocates the tail reverse table once to sorted_len (5).
    add_keyed_row(&mut shard, "c", 100);
    let tail_layout = reverse_slot_layout(&shard, 3);
    for (_, cap, len) in tail_layout {
        assert_eq!(len, 5);
        assert!(cap >= 5);
    }

    // Appending 20 more documents with keys already in the shard dictionary ("a".."e")
    // performs zero reallocations on both sealed and tail reverse vectors.
    for step in 0..20 {
        let key = ["c", "a", "e", "b", "d"][step % 5];
        add_keyed_row(&mut shard, key, 200 + step as i64);
        assert_eq!(reverse_slot_layout(&shard, 0), sealed_0);
        assert_eq!(reverse_slot_layout(&shard, 1), sealed_1);
        assert_eq!(reverse_slot_layout(&shard, 3), tail_layout);
    }

    verify_new_tail_keys_and_freeze(&mut shard, sealed_0, sealed_1);
    std::fs::remove_dir_all(dir).unwrap();
}

fn verify_new_tail_keys_and_freeze(
    shard: &mut SegmentedShard,
    sealed_0: [(usize, usize, usize); 4],
    sealed_1: [(usize, usize, usize); 4],
) {
    // Brand-new tail keys grow only the tail slot; sealed tables stay untouched.
    add_keyed_row(shard, "tail_new_1", -55);
    add_keyed_row(shard, "tail_new_2", 77);
    assert_eq!(reverse_slot_layout(shard, 0), sealed_0);
    assert_eq!(reverse_slot_layout(shard, 1), sealed_1);
    let pre_freeze_tail = reverse_slot_layout(shard, 3);
    for (_, _, len) in pre_freeze_tail {
        assert_eq!(len, 7);
    }

    // freeze_tail moves the tail buffer into the frozen slot in O(1) without touching sealed parts.
    let rows = shard.tail().next_doc_id();
    let _frozen = shard.freeze_tail(schema_tail(), rows).unwrap();
    assert_eq!(reverse_slot_layout(shard, 0), sealed_0);
    assert_eq!(reverse_slot_layout(shard, 1), sealed_1);
    assert_eq!(reverse_slot_layout(shard, 2), pre_freeze_tail);
    for (_, cap, len) in reverse_slot_layout(shard, 3) {
        assert_eq!((cap, len), (0, 0));
    }

    // Post-freeze tail writes leave both sealed and frozen reverse buffers untouched.
    add_keyed_row(shard, "after_freeze", 999);
    assert_eq!(reverse_slot_layout(shard, 0), sealed_0);
    assert_eq!(reverse_slot_layout(shard, 1), sealed_1);
    assert_eq!(reverse_slot_layout(shard, 2), pre_freeze_tail);

    let after_ord = shard.map_integer_key_ord(0, "after_freeze").unwrap();
    assert_eq!(shard.map_integer_value(0, after_ord, 0), None);
    assert_eq!(shard.map_integer_value(0, after_ord, 8), None);
    let last_doc = shard.next_doc_id() - 1;
    assert_eq!(shard.map_integer_value(0, after_ord, last_doc), Some(999));
}

fn s(items: &[&str]) -> Vec<String> {
    items.iter().map(|v| (*v).to_owned()).collect()
}

fn assert_union_dict_invariants(dict: &UnionDict, parts: &[Vec<String>]) {
    assert_eq!(dict.sorted_len, dict.values.len());
    assert!(dict.values.windows(2).all(|w| w[0] < w[1]));
    let mut expected: Vec<String> = parts.iter().flat_map(|p| p.iter().cloned()).collect();
    expected.sort_unstable();
    expected.dedup();
    assert_eq!(dict.values, expected);
    assert_eq!(dict.remaps.len(), parts.len());
    for (ord, val) in dict.values.iter().enumerate() {
        assert_eq!(dict.ord_of(val), Some(ord as u32));
    }
    for (part_idx, part) in parts.iter().enumerate() {
        assert_eq!(dict.remaps[part_idx].len(), part.len());
        for (local, value) in part.iter().enumerate() {
            let global = dict
                .to_global(Source::Sealed(part_idx), local as u32)
                .unwrap();
            assert_eq!(&dict.values[global as usize], value);
        }
    }
}

#[test]
fn union_dict_kway_merge_handles_empty_single_multi_and_unsorted_parts() {
    let empty_dict = UnionDict::build(&[]);
    assert!(empty_dict.values.is_empty());
    assert!(empty_dict.remaps.is_empty());

    let all_empty = vec![s(&[]), s(&[]), s(&[])];
    let refs: Vec<&[String]> = all_empty.iter().map(Vec::as_slice).collect();
    assert_union_dict_invariants(&UnionDict::build(&refs), &all_empty);

    let single_amid_empty = vec![s(&[]), s(&["", "alpha", "λ", "omega"]), s(&[])];
    let refs: Vec<&[String]> = single_amid_empty.iter().map(Vec::as_slice).collect();
    assert_union_dict_invariants(&UnionDict::build(&refs), &single_amid_empty);

    let multi = vec![
        s(&["", "b", "d", "z"]),
        s(&["a", "b", "e", "λ"]),
        s(&[]),
        s(&["", "c", "d", "e", "zz"]),
        s(&["m"]),
    ];
    let refs: Vec<&[String]> = multi.iter().map(Vec::as_slice).collect();
    assert_union_dict_invariants(&UnionDict::build(&refs), &multi);

    // 32 segments sharing identical keys do not bloat values capacity to 32 * K.
    let shared: Vec<Vec<String>> = (0..32).map(|_| s(&["k0", "k1", "k2", "k3"])).collect();
    let refs: Vec<&[String]> = shared.iter().map(Vec::as_slice).collect();
    let merged = UnionDict::build(&refs);
    assert_union_dict_invariants(&merged, &shared);
    assert_eq!(merged.values.capacity(), 4);

    // Legacy unsorted parts still merge into strict byte order with exact remaps.
    let unsorted = vec![s(&["z", "a", "", "m"]), s(&["m", "b", "z"])];
    let refs: Vec<&[String]> = unsorted.iter().map(Vec::as_slice).collect();
    assert_union_dict_invariants(&UnionDict::build(&refs), &unsorted);
}

/// Two sealed parts, a frozen one and a tail, a part's file by itself and a
/// heap store by itself, for a word in some rows, in one and in none.
#[test]
fn counting_a_word_from_a_row_on_agrees_with_the_walk_of_its_postings() {
    let dir = temp_dir("df-from");
    let mut shard = SegmentedShard::open(dir.join("catalog"), schema_tail()).unwrap();
    let add = |shard: &mut SegmentedShard, rows: u32| {
        for _ in 0..rows {
            let doc = shard.next_doc_id();
            let mut terms = vec![("all".to_string(), 1, vec![(0, 3)])];
            if doc % 3 == 1 {
                terms.push(("some".into(), 1, vec![(4, 8)]));
            }
            if doc == 9 {
                terms.push(("one".into(), 1, vec![(9, 12)]));
            }
            let doc_terms = AnalyzedDoc::body(terms, 3);
            shard
                .add_document(doc, String::new(), doc_terms, None)
                .unwrap();
        }
        shard.sync_tail();
    };
    for segment in 0..2 {
        add(&mut shard, 7);
        seal_current_tail(&mut shard, &dir, segment);
    }
    add(&mut shard, 5);
    let rows = shard.tail().next_doc_id();
    shard.freeze_tail(schema_tail(), rows).unwrap();
    add(&mut shard, 4);

    let file = crate::postings::Bm25Reader::open(&dir.join("seg-1.bm25")).unwrap();
    let indexes: [&dyn Bm25Index; 4] = [&shard, &shard.field(0), &file, shard.tail()];
    for (which, index) in indexes.into_iter().enumerate() {
        for (term, first) in ["all", "some", "one", "none"]
            .into_iter()
            .flat_map(|term| (0..26).map(move |first| (term, first)))
        {
            let mut walked = 0;
            index.for_each_doc_tf(term, &mut |doc, _| walked += u32::from(doc >= first));
            let counted = index.df_from(term, first);
            assert_eq!(counted, walked, "index {which}, {term} from {first}");
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}
