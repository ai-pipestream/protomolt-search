//! Inputs of the exact-vector scoring tests: deterministic values, and a
//! segmented store with vector and document-only parts.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use pipestream_search::analyzer::{analyze_document_native, body_spec};
use pipestream_search::exact_vectors::ExactVectorStore;
use pipestream_search::harness::{fit_calibration, seeded_index};
use pipestream_search::live_docs::LiveDocs;
use pipestream_search::postings::Bm25Store;
use pipestream_search::segments::{SegmentCatalog, SegmentSource};
use pipestream_search::vector::EMBEDDED_TURBOVEC;

use crate::scratch::{scratch_path, ScratchPath};

pub(crate) fn fresh_dir(tag: &str) -> ScratchPath {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = scratch_path(&format!("exact-profiled-{tag}-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub(crate) fn deterministic_values(rows: usize, dim: usize, seed: u64) -> Vec<f32> {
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

/// A store over one segment per part, each of so many rows and with or
/// without vectors.
pub(crate) fn build_segmented_store(
    dir: &Path,
    dim: usize,
    parts: &[(usize, bool)],
    values: &[f32],
) -> ExactVectorStore {
    let cal = fit_calibration(dim, 4, values);
    let catalog = SegmentCatalog::open(dir.join("segments")).unwrap();
    let mut base = 0usize;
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
        base += rows;
    }
    ExactVectorStore::from_segments(&catalog.snapshot(), dim).unwrap()
}
