use super::*;
use crate::harness::embedding;

/// An empty process table: nothing runs beside this test.
fn no_processes() -> &'static Path {
    static EMPTY: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    EMPTY.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("protomolt-no-proc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    })
}

fn record_stored(
    index: &Path,
    embedding: &crate::pb::VectorEmbedding,
    stored_dims: u32,
) -> Result<RecordedEmbedding, String> {
    replace(index, embedding, stored_dims, None)
}

fn replace(
    index: &Path,
    embedding: &crate::pb::VectorEmbedding,
    stored_dims: u32,
    replaces: Option<&str>,
) -> Result<RecordedEmbedding, String> {
    let request = OfflineRecord {
        embedding,
        stored_dims,
        proc_root: no_processes(),
        replaces,
    };
    record_embedding_offline(index, request).map(|recording| recording.outcome)
}

/// The fixture stores vectors of 8 dimensions.
fn record(
    index: &Path,
    embedding: &crate::pb::VectorEmbedding,
) -> Result<RecordedEmbedding, String> {
    record_stored(index, embedding, 8)
}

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
    let error = record(&index, &embedding("model-a", 8)).unwrap_err();
    assert!(error.contains("injected directory sync failure"), "{error}");
    assert_eq!(recorded(&index), Some(embedding("model-a", 8)));
    assert_eq!(
        record(&index, &embedding("model-a", 8)),
        Ok(RecordedEmbedding::AlreadyRecorded)
    );
    let error = record(&index, &embedding("model-b", 8)).unwrap_err();
    assert!(
        error.contains("model-a") && error.contains("model-b") && error.contains("--replaces"),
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
        record(&index, &embedding("model-a", 8)),
        Ok(RecordedEmbedding::Recorded)
    );
    let after = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    assert_eq!(after.epoch, before.epoch + 1);
    assert_eq!(after.segments, before.segments);
    assert_eq!(recorded(&index), Some(embedding("model-a", 8)));
    SegmentCatalog::open(root).unwrap();
}

#[test]
fn a_stored_width_other_than_the_shard_s_is_refused() {
    let (_fixture, index) = old_shard("record-stored-width");
    for (dims, stored, says) in [
        (4, 4, "not the 4 of --stored-dims"),
        (16, 16, "not the 16 of --stored-dims"),
        (4, 8, "more than the 4 dimensions"),
    ] {
        let error = record_stored(&index, &embedding("model-a", dims), stored).unwrap_err();
        assert!(error.contains(says), "{dims}/{stored}: {error}");
    }
    assert_eq!(recorded(&index), None);
    // Shortened vectors: the model's 16 dimensions, 8 of them stored.
    assert_eq!(
        record_stored(&index, &embedding("model-a", 16), 8),
        Ok(RecordedEmbedding::Recorded)
    );
}

#[test]
fn a_cut_off_compaction_is_settled_first() {
    let (_fixture, index) = old_shard("record-compaction-marker");
    let marker = crate::compaction::marker_path(&index);
    std::fs::write(&marker, b"moved").unwrap();
    let error = record(&index, &embedding("model-a", 8)).unwrap_err();
    assert!(
        error.contains("compaction") && error.contains("start the node once"),
        "{error}"
    );
    assert_eq!(recorded(&index), None);
    std::fs::remove_file(&marker).unwrap();
    assert_eq!(
        record(&index, &embedding("model-a", 8)),
        Ok(RecordedEmbedding::Recorded)
    );
}

#[test]
fn a_second_run_at_once_is_refused() {
    let (_fixture, index) = old_shard("record-two-runs");
    let root = crate::node::segments_root(&index);
    let held = std::fs::File::open(&root).unwrap();
    held.lock().unwrap();
    let error = record(&index, &embedding("model-a", 8)).unwrap_err();
    assert!(error.contains("another run"), "{error}");
    drop(held);
    assert_eq!(
        record(&index, &embedding("model-a", 8)),
        Ok(RecordedEmbedding::Recorded)
    );
}

#[test]
fn the_new_manifest_keeps_the_old_one_s_mode() {
    use std::os::unix::fs::PermissionsExt;
    let (_fixture, index) = old_shard("record-mode");
    let path = SegmentCatalog::manifest_path(&crate::node::segments_root(&index));
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    record(&index, &embedding("model-a", 8)).unwrap();
    let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o7777;
    assert_eq!(mode, 0o640);
}

#[test]
fn a_shard_without_vectors_or_a_catalog_is_refused() {
    let fixture = publication_fixture("record-no-vectors", &["alpha"]);
    let index = fixture.root.join("shard.tv");
    let error = record(&index, &embedding("model-a", 8)).unwrap_err();
    assert!(error.contains("no segment catalog"), "{error}");
    let catalog = SegmentCatalog::open(crate::node::segments_root(&index)).unwrap();
    let mut keyword_only = source(&fixture, "seg-1", 0);
    keyword_only.vector_path = None;
    keyword_only.exact_vector_path = None;
    catalog.append(keyword_only).unwrap();
    let error = record(&index, &embedding("model-a", 8)).unwrap_err();
    assert!(error.contains("no sealed vectors"), "{error}");
}

#[test]
fn a_record_written_by_hand_is_corrected_by_naming_its_model() {
    let (_fixture, index) = old_shard("record-replaced");
    record(&index, &embedding("model-typo", 8)).unwrap();
    let error = replace(&index, &embedding("model-a", 8), 8, Some("model-other")).unwrap_err();
    assert!(
        error.contains("model-typo") && error.contains("model-other"),
        "{error}"
    );
    assert_eq!(recorded(&index), Some(embedding("model-typo", 8)));
    assert_eq!(
        replace(&index, &embedding("model-a", 8), 8, Some("model-typo")),
        Ok(RecordedEmbedding::Recorded)
    );
    assert_eq!(recorded(&index), Some(embedding("model-a", 8)));
    // Still the operator's word alone: a second correction goes too.
    assert_eq!(
        replace(&index, &embedding("model-b", 8), 8, Some("model-a")),
        Ok(RecordedEmbedding::Recorded)
    );
}

#[test]
fn a_record_is_not_replaced_once_a_node_added_vectors_under_it() {
    let (fixture, index) = old_shard("record-replaced-after-a-seal");
    record(&index, &embedding("model-a", 8)).unwrap();
    let catalog = SegmentCatalog::open(crate::node::segments_root(&index)).unwrap();
    catalog
        .append_recording(source(&fixture, "seg-2", 2), Some(&embedding("model-a", 8)))
        .unwrap();
    drop(catalog);
    let error = replace(&index, &embedding("model-b", 8), 8, Some("model-a")).unwrap_err();
    assert!(
        error.contains("a node saved") && error.contains("rebuild"),
        "{error}"
    );
    assert_eq!(recorded(&index), Some(embedding("model-a", 8)));
}

/// Rows replaced in one update: retiring rows alone leaves the record the
/// operator's, replacing them with vectors a node wrote makes it the node's.
#[test]
fn a_record_is_not_replaced_once_an_update_replaced_rows_with_vectors() {
    let (fixture, index) = old_shard("record-replaced-after-an-update");
    record(&index, &embedding("model-a", 8)).unwrap();
    let catalog = SegmentCatalog::open(crate::node::segments_root(&index)).unwrap();
    let epoch = catalog.snapshot().epoch();
    catalog
        .commit_rows(epoch, &[retire("seg-1", &[0])], vec![])
        .unwrap();
    drop(catalog);
    assert_eq!(
        replace(&index, &embedding("model-b", 8), 8, Some("model-a")),
        Ok(RecordedEmbedding::Recorded)
    );
    let catalog = SegmentCatalog::open(crate::node::segments_root(&index)).unwrap();
    let replaced = vec![source(&fixture, "seg-2", 2)];
    let epoch = catalog.snapshot().epoch();
    catalog
        .commit_rows(epoch, &[retire("seg-1", &[1])], replaced)
        .unwrap();
    drop(catalog);
    let error = replace(&index, &embedding("model-c", 8), 8, Some("model-b")).unwrap_err();
    assert!(
        error.contains("a node saved") && error.contains("rebuild"),
        "{error}"
    );
    assert_eq!(recorded(&index), Some(embedding("model-b", 8)));
}

#[test]
fn a_record_a_node_saved_is_never_replaced() {
    let (fixture, index) = old_shard("record-node-saved");
    let root = crate::node::segments_root(&index);
    std::fs::remove_dir_all(&root).unwrap();
    let catalog = SegmentCatalog::open(&root).unwrap();
    catalog
        .append_recording(source(&fixture, "seg-1", 0), Some(&embedding("model-a", 8)))
        .unwrap();
    drop(catalog);
    for replaces in [None, Some("model-a")] {
        let error = replace(&index, &embedding("model-b", 8), 8, replaces).unwrap_err();
        assert!(error.contains("a node saved"), "{replaces:?}: {error}");
    }
    let error = replace(&index, &embedding("model-a", 8), 8, Some("model-x"));
    assert_eq!(error, Ok(RecordedEmbedding::AlreadyRecorded));
}

#[test]
fn replacing_over_no_record_is_refused() {
    let (_fixture, index) = old_shard("record-replaces-nothing");
    let error = replace(&index, &embedding("model-a", 8), 8, Some("model-x")).unwrap_err();
    assert!(error.contains("replaces nothing"), "{error}");
}
