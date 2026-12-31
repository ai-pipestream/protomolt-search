use super::*;
use crate::harness::embedding;

/// A catalog with vectors and no recorded embedding, as shards were built
/// before they recorded one, at the index path `<fixture>/shard.tv`.
fn old_shard(name: &str) -> (Fixture, PathBuf) {
    let fixture = publication_fixture(name, &["alpha", "beta"]);
    let index = fixture.root.join("shard.tv");
    let catalog = SegmentCatalog::open(crate::node::segments_root(&index)).unwrap();
    catalog.append(source(&fixture, "seg-1", 0)).unwrap();
    assert!(catalog.snapshot().manifest().embedding.is_none());
    (fixture, index)
}

fn recorded(index: &Path) -> Option<crate::pb::VectorEmbedding> {
    let root = crate::node::segments_root(index);
    let manifest = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    manifest.embedding.map(|held| held.decode().unwrap())
}

#[test]
fn a_stop_after_the_rename_leaves_the_record_and_a_rerun_writes_nothing() {
    let (_fixture, index) = old_shard("record-stop-after-rename");
    FAIL_SET_SYNC.with(|fail| fail.set(true));
    let error = record_embedding_offline(&index, &embedding("model-a", 8)).unwrap_err();
    assert!(error.contains("injected directory sync failure"), "{error}");
    assert_eq!(recorded(&index), Some(embedding("model-a", 8)));
    assert_eq!(
        record_embedding_offline(&index, &embedding("model-a", 8)),
        Ok(RecordedEmbedding::AlreadyRecorded)
    );
    let error = record_embedding_offline(&index, &embedding("model-b", 8)).unwrap_err();
    assert!(
        error.contains("model-a") && error.contains("model-b") && error.contains("never"),
        "{error}"
    );
}

#[test]
fn a_stop_before_the_rename_leaves_the_old_catalog_and_a_rerun_records() {
    let (_fixture, index) = old_shard("record-stop-before-rename");
    let root = crate::node::segments_root(&index);
    let before = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    // What a stop between writing the new manifest and its rename leaves.
    let mut leftover = SegmentCatalog::manifest_path(&root).into_os_string();
    leftover.push(".tmp-4000000");
    std::fs::write(&leftover, b"{\"half\":").unwrap();
    assert_eq!(recorded(&index), None);
    assert_eq!(
        record_embedding_offline(&index, &embedding("model-a", 8)),
        Ok(RecordedEmbedding::Recorded)
    );
    let after = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    assert_eq!(after.epoch, before.epoch + 1);
    assert_eq!(after.segments, before.segments);
    assert_eq!(recorded(&index), Some(embedding("model-a", 8)));
    SegmentCatalog::open(root).unwrap();
}

#[test]
fn vectors_wider_than_the_named_dimensions_are_refused() {
    let (_fixture, index) = old_shard("record-too-narrow");
    let error = record_embedding_offline(&index, &embedding("model-a", 4)).unwrap_err();
    assert!(
        error.contains("8 dimensions") && error.contains('4'),
        "{error}"
    );
    assert_eq!(recorded(&index), None);
}

#[test]
fn a_shard_without_vectors_or_a_catalog_is_refused() {
    let fixture = publication_fixture("record-no-vectors", &["alpha"]);
    let index = fixture.root.join("shard.tv");
    let error = record_embedding_offline(&index, &embedding("model-a", 8)).unwrap_err();
    assert!(error.contains("no segment catalog"), "{error}");
    let catalog = SegmentCatalog::open(crate::node::segments_root(&index)).unwrap();
    let mut keyword_only = source(&fixture, "seg-1", 0);
    keyword_only.vector_path = None;
    keyword_only.exact_vector_path = None;
    catalog.append(keyword_only).unwrap();
    let error = record_embedding_offline(&index, &embedding("model-a", 8)).unwrap_err();
    assert!(error.contains("no sealed vectors"), "{error}");
}
