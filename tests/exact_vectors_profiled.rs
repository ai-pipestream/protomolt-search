//! Bitwise parity and segment-local page accounting for
//! [`ExactVectorStore::score_slots_profiled`].

use std::collections::HashSet;
use std::path::Path;

use pipestream_search::exact_vectors::{dot, ExactVectorStore, ScoredSlots};

#[path = "common/scratch.rs"]
mod scratch;

#[path = "common/exact_vector_fixtures.rs"]
mod fixtures;
use fixtures::{build_segmented_store, deterministic_values, fresh_dir};

const HEADER_BYTES: usize = 80;
const PAGE_BYTES: usize = 4096;

#[derive(Clone, Copy)]
struct Span {
    base: usize,
    end: usize,
    map_id: Option<usize>,
}

const fn span(base: usize, end: usize, map_id: Option<usize>) -> Span {
    Span { base, end, map_id }
}

struct Oracle<'a> {
    dim: usize,
    values: &'a [f32],
    spans: &'a [Span],
}

impl Oracle<'_> {
    /// Check the scores and what is told of the work, and return its tasks.
    fn verify(
        &self,
        store: &ExactVectorStore,
        query: &[f32],
        slots: &[usize],
        parallel: usize,
    ) -> usize {
        let actual = store.score_slots_profiled(query, slots, parallel).unwrap();
        let row_bytes = self.dim * std::mem::size_of::<f32>();
        let mut expected_rows = Vec::new();
        let mut pages = HashSet::new();
        for &slot in slots {
            let Some(found) = self.spans.iter().find(|s| s.base <= slot && slot < s.end) else {
                continue;
            };
            let row = &self.values[slot * self.dim..(slot + 1) * self.dim];
            expected_rows.push((slot, dot(row, query)));
            if let Some(id) = found.map_id {
                let start = HEADER_BYTES + (slot - found.base) * row_bytes;
                let end = start + row_bytes - 1;
                for page in (start / PAGE_BYTES)..=(end / PAGE_BYTES) {
                    pages.insert((id, page));
                }
            }
        }
        assert_bitwise_rows(&actual, &expected_rows);
        assert_eq!(actual.pages_touched, pages.len() as u64);
        assert_eq!(
            actual.logical_bytes,
            (expected_rows.len() * row_bytes) as u64
        );
        if parallel == 1 {
            let plain = store.score_slots(query, slots).unwrap();
            assert_eq!(plain.len(), expected_rows.len());
            for ((s_a, v_a), (s_b, v_b)) in plain.iter().zip(&expected_rows) {
                assert_eq!((s_a, v_a.to_bits()), (s_b, v_b.to_bits()));
            }
        }
        actual.tasks as usize
    }
}

fn assert_bitwise_rows(actual: &ScoredSlots, expected: &[(usize, f32)]) {
    assert_eq!(actual.rows.len(), expected.len());
    for (idx, (&(s_a, v_a), &(s_e, v_e))) in actual.rows.iter().zip(expected).enumerate() {
        assert_eq!(
            (s_a, v_a.to_bits()),
            (s_e, v_e.to_bits()),
            "mismatch at {idx}"
        );
    }
}

/// A segmented store of `parts`, and the slots of each part with vectors.
fn segmented_case(
    dir: &Path,
    dim: usize,
    parts: &[(usize, bool)],
    values: &[f32],
) -> (ExactVectorStore, Vec<Span>) {
    let (mut spans, mut base) = (Vec::new(), 0usize);
    for (idx, &(rows, has_vec)) in parts.iter().enumerate() {
        if has_vec {
            spans.push(span(base, base + rows, Some(idx + 1)));
        }
        base += rows;
    }
    (build_segmented_store(dir, dim, parts, values), spans)
}

fn build_all_variant_cases(
    dir: &Path,
    dim: usize,
    total: usize,
    split: usize,
    values: &[f32],
) -> Vec<(ExactVectorStore, Vec<Span>)> {
    let building = ExactVectorStore::from_values(dim, values.to_vec()).unwrap();
    let mut spilled = ExactVectorStore::spilling(&dir.join("spilled.f32"), Some(dim)).unwrap();
    spilled.append(values, dim).unwrap();
    let mapped = ExactVectorStore::from_values(dim, values.to_vec())
        .unwrap()
        .write(&dir.join("mapped.f32"))
        .unwrap();
    let mut app_map = ExactVectorStore::from_values(dim, values[..split * dim].to_vec())
        .unwrap()
        .write(&dir.join("appended-base.f32"))
        .unwrap();
    app_map.append(&values[split * dim..], dim).unwrap();
    let (seg, seg_spans) = segmented_case(
        &dir.join("seg-full"),
        dim,
        &[(137, true), (43, false), (189, true), (231, true)],
        values,
    );
    let (mut app_seg, mut app_seg_spans) = segmented_case(
        &dir.join("seg-app"),
        dim,
        &[(137, true), (43, false), (230, true)],
        &values[..split * dim],
    );
    app_seg.append(&values[split * dim..], dim).unwrap();
    app_seg_spans.push(span(split, total, None));
    vec![
        (building, vec![span(0, total, None)]),
        (spilled, vec![span(0, total, None)]),
        (mapped, vec![span(0, total, Some(1))]),
        (
            app_map,
            vec![span(0, split, Some(1)), span(split, total, None)],
        ),
        (seg, seg_spans),
        (app_seg, app_seg_spans),
    ]
}

fn build_slot_patterns(total_rows: usize) -> Vec<Vec<usize>> {
    let mut boundary_dups: Vec<usize> = (0..total_rows).collect();
    boundary_dups[256] = boundary_dups[255];
    boundary_dups[512] = boundary_dups[511];
    let unsorted: Vec<usize> = (0..680usize)
        .map(|i| match i % 11 {
            0 => total_rows + i,
            1 => 150,
            2 => (i * 37) % total_rows,
            _ => (total_rows - 1) - ((i * 73) % total_rows),
        })
        .collect();
    vec![
        Vec::new(),
        vec![total_rows, total_rows + 50, usize::MAX, 137, 150, 179],
        (0..total_rows).collect(),
        (0..total_rows + 40).step_by(2).collect(),
        boundary_dups,
        unsorted,
    ]
}

#[test]
fn bitwise_parity_across_all_storage_variants_and_slot_patterns() {
    let dir = fresh_dir("all-variants");
    // Rows long enough that half of them give two threads something to do.
    let (dim, total, split) = (1984usize, 600usize, 410usize);
    let values = deterministic_values(total, dim, 0x4020_0001);
    let query = deterministic_values(1, dim, 0x4020_0002);
    let cases = build_all_variant_cases(&dir, dim, total, split, &values);
    for slots in build_slot_patterns(total) {
        for (store, spans) in &cases {
            let oracle = Oracle {
                dim,
                values: &values,
                spans,
            };
            assert_eq!(oracle.verify(store, &query, &slots, 1), 1);
            let tasks = oracle.verify(store, &query, &slots, 4);
            assert_eq!(tasks > 1, slots.len() > 100, "{tasks} tasks");
        }
    }
}

#[test]
fn segmented_non_page_multiple_parts_track_segment_local_pages() {
    let dir = fresh_dir("seg-pages");
    let (dim, total) = (304usize, 318usize);
    let values = deterministic_values(total, dim, 0x4020_1111);
    let query = deterministic_values(1, dim, 0x4020_2222);
    let parts = [(7, true), (5, false), (11, true), (295, true)];
    let (seg, spans) = segmented_case(&dir, dim, &parts, &values);

    // Global slot 15 is part 2's local slot 3: bytes 3728..4944 straddle pages
    // 0 and 1 in part 2's file, whereas fictional global offset 18320..19536
    // would sit inside a single page.
    assert_eq!(
        seg.score_slots_profiled(&query, &[15], 1)
            .unwrap()
            .pages_touched,
        2
    );
    let two_files = seg
        .score_slots_profiled(&query, &[12, 8, 0, 12], 1)
        .unwrap();
    assert_eq!(two_files.pages_touched, 2);

    let once = (0..318).rev().flat_map(|s| [s, (s * 19) % 325]);
    let unsorted: Vec<usize> = once.cycle().take(4000).collect();
    let oracle = Oracle {
        dim,
        values: &values,
        spans: &spans,
    };
    assert_eq!(oracle.verify(&seg, &query, &unsorted, 1), 1);
    assert_eq!(oracle.verify(&seg, &query, &unsorted, 4), 4);
}

#[test]
fn multi_page_rows_and_chunk_boundary_duplicates_count_exact_pages() {
    let dir = fresh_dir("multi-page");
    let (dim, total) = (1104usize, 280usize);
    let values = deterministic_values(total, dim, 0x4020_3333);
    let query = deterministic_values(1, dim, 0x4020_4444);
    let (seg, spans) = segmented_case(&dir, dim, &[(5, true), (3, false), (272, true)], &values);

    let oracle = Oracle {
        dim,
        values: &values,
        spans: &spans,
    };
    let mut slots: Vec<usize> = (0..1019).map(|i| 8 + (i / 5)).collect();
    slots.extend([260, 260, 260, 260, 279]);
    assert!(slots.is_sorted());
    for at in [256, 512, 768] {
        assert_eq!(slots[at - 1], slots[at], "two threads score the row");
    }
    assert_eq!(oracle.verify(&seg, &query, &slots, 1), 1);
    assert_eq!(oracle.verify(&seg, &query, &slots, 4), 4);

    slots.reverse();
    assert_eq!(oracle.verify(&seg, &query, &slots, 1), 1);
    assert_eq!(oracle.verify(&seg, &query, &slots, 4), 4);
}

#[test]
fn query_validation_runs_before_empty_or_out_of_bounds_shortcuts() {
    assert!(ExactVectorStore::empty(None)
        .score_slots_profiled(&[1.0], &[], 1)
        .is_err());

    let store = ExactVectorStore::from_values(4, vec![1.0; 8]).unwrap();
    assert!(store.score_slots_profiled(&[1.0, 2.0], &[], 1).is_err());
    assert!(store
        .score_slots_profiled(&[1.0, f32::NAN, 2.0, 3.0], &[99], 4)
        .is_err());
    assert!(store
        .score_slots_profiled(&[1.0, f32::INFINITY, 2.0, 3.0], &[], 1)
        .is_err());

    let empty = store
        .score_slots_profiled(&[1.0, 2.0, 3.0, 4.0], &[], 4)
        .unwrap();
    assert!(empty.rows.is_empty());
    assert_eq!(
        (empty.pages_touched, empty.logical_bytes, empty.tasks),
        (0, 0, 1)
    );
}
