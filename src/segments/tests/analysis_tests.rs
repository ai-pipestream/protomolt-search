//! The segments of one set agree on the analysis of each text field.

use super::*;
use crate::segmented::SegmentedShard;

const FIELDS: [&str; 2] = ["body", "title"];

/// Publish one segment of a document after the other into `root`. Each
/// comes with the analyzer fingerprints it names for the two fields, 0 for
/// none.
fn publish(root: &Path, segments: &[[u64; 2]]) -> Result<(), String> {
    let _ = std::fs::remove_dir_all(root);
    let catalog = SegmentCatalog::open(root.join("catalog"))?;
    let (bm25, live_docs) = (root.join("documents.bm25"), root.join("live-docs.bin"));
    LiveDocs::default().write(&live_docs, 1).unwrap();
    for (base, fingerprints) in segments.iter().enumerate() {
        let mut store = Bm25Store::with_text_fields(&FIELDS);
        store.add_document(0, "text".into(), AnalyzedDoc::body(Vec::new(), 0));
        for (field, &fingerprint) in fingerprints.iter().enumerate() {
            store.set_analysis_fingerprint(field, fingerprint)?;
        }
        store.save(&bm25).unwrap();
        catalog.append(SegmentSource {
            multi_res_path: None,
            segment_id: &format!("segment-{base}"),
            generation: 1,
            base_label: base as u64,
            backend_kind: "",
            vector_path: None,
            exact_vector_path: None,
            bm25_path: &bm25,
            live_docs_path: &live_docs,
            partition_column: None,
            parents_colocated: false,
        })?;
    }
    Ok(())
}

/// The shard over the catalog in `root`, opened again.
fn reopen(root: &Path) -> SegmentedShard {
    let tail = Bm25Store::with_text_fields(&FIELDS);
    SegmentedShard::open(root.join("catalog"), tail).unwrap()
}

fn directory(test: &str) -> PathBuf {
    std::env::temp_dir().join(format!("segment-analysis-{test}-{}", std::process::id()))
}

#[test]
fn a_segment_can_leave_the_analysis_of_a_field_open() {
    let root = directory("open");
    publish(&root, &[[0, 0], [5, 0], [0, 7], [5, 7], [0, 0]]).unwrap();
    let mut shard = reopen(&root);
    let known = [0, 1].map(|field| shard.analysis_fingerprint(field));
    assert_eq!(known, [5, 7], "whichever segment names it");
    for (field, other) in [(0, 6), (1, 5)] {
        let refused = shard.set_analysis_fingerprint(field, other).unwrap_err();
        assert!(refused.contains("was sealed under"), "{refused}");
    }
    shard.set_analysis_fingerprint(0, 5).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// Also when the two are not next to each other.
#[test]
fn a_set_with_two_analyzers_for_a_field_is_refused() {
    let root = directory("two");
    for segments in [[[5, 7], [0, 0], [6, 7]], [[5, 0], [5, 7], [5, 8]]] {
        let refused = publish(&root, &segments).unwrap_err();
        assert!(refused.contains("mixes analysis fingerprints"), "{refused}");
        assert_eq!(reopen(&root).sealed_parts(), 2, "the others stay");
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// The rows of a seal in flight are in no segment yet, and the tail is new.
#[test]
fn the_rows_being_sealed_name_an_analysis_too() {
    let root = directory("in-flight");
    publish(&root, &[[5, 0]]).unwrap();
    let mut shard = reopen(&root);
    shard.set_analysis_fingerprint(1, 7).unwrap();
    let fresh = Bm25Store::with_text_fields(&FIELDS);
    shard.freeze_tail(fresh, 1).unwrap();
    assert_eq!(shard.analysis_fingerprint(1), 7);
    let refused = shard.set_analysis_fingerprint(1, 8).unwrap_err();
    assert!(refused.contains("was sealed under"), "{refused}");
    std::fs::remove_dir_all(root).unwrap();
}

/// The same for text whose row names no analyzer.
#[test]
fn text_without_an_analyzer_in_the_rows_being_sealed_takes_no_named_one() {
    let root = directory("in-flight-unnamed");
    publish(&root, &[[0, 0]]).unwrap();
    let mut shard = reopen(&root);
    let words = AnalyzedDoc::body(vec![("text".into(), 1, vec![(0, 4)])], 1);
    shard.add_document(1, "text".into(), words, None).unwrap();
    let fresh = Bm25Store::with_text_fields(&FIELDS);
    shard.freeze_tail(fresh, 1).unwrap();
    let refused = shard.set_analysis_fingerprint(0, 5).unwrap_err();
    assert!(refused.contains("names no analyzer"), "{refused}");
    shard.set_analysis_fingerprint(0, 0).unwrap();
    shard.set_analysis_fingerprint(1, 7).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// The manifest repeats what the documents file of a segment says, and the
/// shard refuses queries and writes by it.
#[test]
fn a_manifest_that_names_another_analysis_than_its_segment_is_refused() {
    let root = directory("manifest");
    publish(&root, &[[5, 7], [5, 7]]).unwrap();
    let catalog = root.join("catalog");
    let manifest = SegmentCatalog::read_manifest(&catalog).unwrap().unwrap();
    for claimed in [&[5, 0][..], &[0, 0], &[5, 8], &[5], &[5, 7, 9]] {
        let mut altered = manifest.clone();
        for segment in &mut altered.segments {
            segment.analysis_fingerprints = claimed.to_vec();
        }
        write_manifest_file(&SegmentCatalog::manifest_path(&catalog), &altered).unwrap();
        let refused = OpenedSegmentSet::open(&catalog).err();
        let refused = refused.unwrap_or_else(|| panic!("{claimed:?} is not in the segments"));
        assert!(refused.contains("differ from its artifacts"), "{refused}");
    }
    write_manifest_file(&SegmentCatalog::manifest_path(&catalog), &manifest).unwrap();
    assert_eq!(reopen(&root).analysis_fingerprint(1), 7);
    std::fs::remove_dir_all(root).unwrap();
}
