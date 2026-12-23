//! Bitwise parity, segment-local page accounting, and allocation bounds for
//! [`ExactVectorStore::score_slots_profiled`].

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::RwLock;

use pipestream_search::analyzer::{analyze_document_native, body_spec};
use pipestream_search::exact_vectors::{dot, ExactVectorStore, ScoredSlots};
use pipestream_search::harness::{fit_calibration, seeded_index};
use pipestream_search::live_docs::LiveDocs;
use pipestream_search::postings::Bm25Store;
use pipestream_search::segments::{SegmentCatalog, SegmentSource};
use pipestream_search::vector::EMBEDDED_TURBOVEC;

#[path = "common/scratch.rs"]
mod scratch;
use scratch::{scratch_path, ScratchPath};

const HEADER_BYTES: usize = 80;
const PAGE_BYTES: usize = 4096;
const MIN_ROWS_PER_TASK: usize = 256;

struct CountingAlloc;

static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static TEST_GATE: RwLock<()> = RwLock::new(());

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

fn count_allocs<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = ALLOC_COUNT.load(Ordering::Relaxed);
    let out = f();
    let after = ALLOC_COUNT.load(Ordering::Relaxed);
    (out, after.saturating_sub(before))
}

fn fresh_dir(tag: &str) -> ScratchPath {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = scratch_path(&format!("exact-profiled-{tag}-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn deterministic_values(rows: usize, dim: usize, seed: u64) -> Vec<f32> {
    let mut state = seed ^ 0x9E37_79B9_7F4A_7C15;
    (0..rows * dim)
        .map(|i| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let raw = (state.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 40) as i32;
            ((raw % 2049) - 1024) as f32 / 512.0 + ((i % 17) as f32 * 0.003_906_25)
        })
        .collect()
}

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
    fn verify(&self, store: &ExactVectorStore, query: &[f32], slots: &[usize], parallel: usize) {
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
        let tasks = parallel
            .max(1)
            .min(expected_rows.len().div_ceil(MIN_ROWS_PER_TASK).max(1)) as u32;
        assert_bitwise_rows(&actual, &expected_rows);
        assert_eq!(actual.pages_touched, pages.len() as u64);
        assert_eq!(
            actual.logical_bytes,
            (expected_rows.len() * row_bytes) as u64
        );
        assert_eq!(actual.tasks, tasks);
        if parallel == 1 {
            let plain = store.score_slots(query, slots).unwrap();
            assert_eq!(plain.len(), expected_rows.len());
            for ((s_a, v_a), (s_b, v_b)) in plain.iter().zip(&expected_rows) {
                assert_eq!((s_a, v_a.to_bits()), (s_b, v_b.to_bits()));
            }
        }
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

fn write_segment_stage(
    stage: &Path,
    dim: usize,
    rows: usize,
    slice: Option<&[f32]>,
    calibration: (&[f32], &[f32]),
) {
    std::fs::create_dir_all(stage).unwrap();
    let mut docs = Bm25Store::with_text_fields(&["body"]);
    let analyzed = analyze_document_native("word", Some(&body_spec())).unwrap();
    for row in 0..rows as u32 {
        docs.add_document(row, "word".into(), analyzed.clone());
    }
    docs.save(&stage.join("documents.bm25")).unwrap();
    LiveDocs::default()
        .write(&stage.join("live.bin"), rows as u64)
        .unwrap();
    if let Some(vectors) = slice {
        let mut index = seeded_index(dim, 4, calibration.0, calibration.1);
        index.add(vectors, dim).unwrap();
        index.prepare().unwrap();
        index.write(&stage.join("vector.index")).unwrap();
        ExactVectorStore::from_values(dim, vectors.to_vec())
            .unwrap()
            .write(&stage.join("vectors.f32"))
            .unwrap();
    }
}

fn build_segmented_store(
    dir: &Path,
    dim: usize,
    parts: &[(usize, bool)],
    values: &[f32],
) -> (ExactVectorStore, Vec<Span>) {
    let cal = fit_calibration(dim, 4, values);
    let catalog = SegmentCatalog::open(dir.join("segments")).unwrap();
    let (mut spans, mut base) = (Vec::new(), 0usize);
    for (idx, &(rows, has_vec)) in parts.iter().enumerate() {
        let stage = dir.join(format!("part-{idx}"));
        let slice = has_vec.then(|| &values[base * dim..(base + rows) * dim]);
        write_segment_stage(&stage, dim, rows, slice, (&cal.0, &cal.1));
        let (image, exact) = (stage.join("vector.index"), stage.join("vectors.f32"));
        let (bm25, live) = (stage.join("documents.bm25"), stage.join("live.bin"));
        catalog
            .append(SegmentSource {
                multi_res_path: None,
                segment_id: &format!("seg-{idx}"),
                generation: idx as u64 + 1,
                base_label: base as u64,
                backend_kind: if has_vec { EMBEDDED_TURBOVEC } else { "" },
                vector_path: has_vec.then_some(image.as_path()),
                exact_vector_path: has_vec.then_some(exact.as_path()),
                bm25_path: &bm25,
                live_docs_path: &live,
                partition_column: None,
                parents_colocated: false,
            })
            .unwrap();
        if has_vec {
            spans.push(span(base, base + rows, Some(idx + 1)));
        }
        base += rows;
    }
    (
        ExactVectorStore::from_segments(&catalog.snapshot(), dim).unwrap(),
        spans,
    )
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
    let (seg, seg_spans) = build_segmented_store(
        &dir.join("seg-full"),
        dim,
        &[(137, true), (43, false), (189, true), (231, true)],
        values,
    );
    let (mut app_seg, mut app_seg_spans) = build_segmented_store(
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
    let _gate = TEST_GATE.read().unwrap_or_else(|e| e.into_inner());
    let dir = fresh_dir("all-variants");
    let (dim, total, split) = (304usize, 600usize, 410usize);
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
            oracle.verify(store, &query, &slots, 1);
            oracle.verify(store, &query, &slots, 4);
        }
    }
}

#[test]
fn segmented_non_page_multiple_parts_track_segment_local_pages() {
    let _gate = TEST_GATE.read().unwrap_or_else(|e| e.into_inner());
    let dir = fresh_dir("seg-pages");
    let (dim, total) = (304usize, 318usize);
    let values = deterministic_values(total, dim, 0x4020_1111);
    let query = deterministic_values(1, dim, 0x4020_2222);
    let parts = [(7, true), (5, false), (11, true), (295, true)];
    let (seg, spans) = build_segmented_store(&dir, dim, &parts, &values);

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

    let unsorted: Vec<usize> = (0..318).rev().flat_map(|s| [s, (s * 19) % 325]).collect();
    let oracle = Oracle {
        dim,
        values: &values,
        spans: &spans,
    };
    oracle.verify(&seg, &query, &unsorted, 1);
    oracle.verify(&seg, &query, &unsorted, 4);
}

#[test]
fn multi_page_rows_and_chunk_boundary_duplicates_count_exact_pages() {
    let _gate = TEST_GATE.read().unwrap_or_else(|e| e.into_inner());
    let dir = fresh_dir("multi-page");
    let (dim, total) = (1104usize, 280usize);
    let values = deterministic_values(total, dim, 0x4020_3333);
    let query = deterministic_values(1, dim, 0x4020_4444);
    let (seg, spans) =
        build_segmented_store(&dir, dim, &[(5, true), (3, false), (272, true)], &values);

    let oracle = Oracle {
        dim,
        values: &values,
        spans: &spans,
    };
    let mut slots: Vec<usize> = (0..255).map(|i| 8 + (i / 2)).collect();
    slots.extend([260, 260, 260, 260, 279]);
    assert!(slots.is_sorted());
    oracle.verify(&seg, &query, &slots, 1);
    oracle.verify(&seg, &query, &slots, 4);

    slots.reverse();
    oracle.verify(&seg, &query, &slots, 1);
    oracle.verify(&seg, &query, &slots, 4);
}

#[test]
fn query_validation_runs_before_empty_or_out_of_bounds_shortcuts() {
    let _gate = TEST_GATE.read().unwrap_or_else(|e| e.into_inner());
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

#[test]
fn scoring_loop_avoids_btreeset_and_per_row_spill_allocations() {
    let _exclusive = TEST_GATE.write().unwrap_or_else(|e| e.into_inner());
    let dir = fresh_dir("alloc-bounds");
    let (dim, total) = (64usize, 2048usize);
    let values = deterministic_values(total, dim, 0x4020_5555);
    let query = deterministic_values(1, dim, 0x4020_6666);

    let mapped = ExactVectorStore::from_values(dim, values.clone())
        .unwrap()
        .write(&dir.join("mapped.f32"))
        .unwrap();
    let mut spilled = ExactVectorStore::spilling(&dir.join("spilled.f32"), Some(dim)).unwrap();
    spilled.append(&values, dim).unwrap();
    let parts = [(500, true), (48, false), (700, true), (800, true)];
    let (segmented, _) = build_segmented_store(&dir.join("seg"), dim, &parts, &values);

    let asc_1k: Vec<usize> = (0..1024).collect();
    let asc_2k: Vec<usize> = (0..2048).collect();
    let rev_1k: Vec<usize> = (0..1024).rev().collect();
    let rev_2k: Vec<usize> = (0..2048).rev().collect();

    let (m_res, m_allocs) = count_allocs(|| mapped.score_slots_profiled(&query, &asc_1k, 1));
    assert_eq!((m_res.unwrap().rows.len(), m_allocs), (1024, 1));
    let (g_res, g_allocs) = count_allocs(|| segmented.score_slots_profiled(&query, &asc_1k, 1));
    assert_eq!((g_res.unwrap().rows.len(), g_allocs), (976, 1));
    let (s_res, s_allocs) = count_allocs(|| spilled.score_slots_profiled(&query, &asc_1k, 1));
    assert_eq!((s_res.unwrap().rows.len(), s_allocs), (1024, 2));
    let (_, su_allocs) = count_allocs(|| spilled.score_slots_profiled(&query, &rev_1k, 1));
    assert_eq!(su_allocs, 3);

    for store in [&mapped, &segmented, &spilled] {
        let _ = store.score_slots_profiled(&query, &asc_1k, 4).unwrap();
        let (_, a1) = count_allocs(|| store.score_slots_profiled(&query, &asc_1k, 4).unwrap());
        let (_, a2) = count_allocs(|| store.score_slots_profiled(&query, &asc_2k, 4).unwrap());
        assert!(
            a1 <= 32 && a2 <= 32 && a2 <= a1 + 2,
            "parallel ascending allocs scaled with rows: {a1} vs {a2}"
        );
        let (_, u1) = count_allocs(|| store.score_slots_profiled(&query, &rev_1k, 4).unwrap());
        let (_, u2) = count_allocs(|| store.score_slots_profiled(&query, &rev_2k, 4).unwrap());
        assert!(
            u1 <= 32 && u2 <= 32 && u2 <= u1 + 2,
            "parallel unsorted allocs scaled with rows: {u1} vs {u2}"
        );
    }
}
