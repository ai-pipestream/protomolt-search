//! Opening a WAL shard whose segment-set manifest is on disk but cannot be
//! read: the open refuses and changes nothing, instead of reading the
//! catalog as empty and cutting the log back to a tip of 0. Not even the
//! copies a finished cutover left go: the open retires them as its last
//! step.

use std::collections::BTreeMap;

use super::*;
use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::pb::AddDocumentsRequest;
use crate::vector::EMBEDDED_TURBOVEC;

#[path = "first_log_tests.rs"]
mod first_log;
#[path = "install_crash_tests.rs"]
mod install_crash;
#[path = "kept_embedding_tests.rs"]
mod kept_embedding;
#[path = "kept_rows_tests.rs"]
mod kept_rows;
#[path = "last_flush_tests.rs"]
mod last_flush;
#[path = "late_calibration_tests.rs"]
mod late_calibration;
#[path = "log_loss_tests.rs"]
mod log_loss;
#[path = "log_trouble_tests.rs"]
mod log_trouble;
#[path = "missing_manifest_tests.rs"]
mod missing_manifest;
#[path = "overlapping_compactions_tests.rs"]
mod overlapping_compactions;
#[path = "seal_crash_tests.rs"]
mod seal_crash;
#[path = "stat_error_tests.rs"]
mod stat_error;
#[path = "swap_recovery_tests.rs"]
mod swap_recovery;
#[path = "wal_bind_tests.rs"]
mod wal_bind;
#[path = "wal_clock_tests.rs"]
mod wal_clock;
#[path = "wal_collection_tests.rs"]
mod wal_collection;
#[path = "wal_cutover_tests.rs"]
mod wal_cutover;
#[path = "wal_fence_tests.rs"]
mod wal_fence;
#[path = "wal_write_memory_tests.rs"]
mod wal_write_memory;

const DIM: usize = 64;

/// A WAL shard over a fresh catalog in its own directory.
fn wal_shard(label: &str) -> (NodeConfig, NodeServiceImpl) {
    wal_shard_at(label, 0)
}

/// [`wal_shard`] whose rows are numbered from `slot_offset`.
fn wal_shard_at(label: &str, slot_offset: u64) -> (NodeConfig, NodeServiceImpl) {
    let config = shard_config(label, slot_offset);
    (
        config.clone(),
        NodeServiceImpl::new(Some(fresh_index()), config),
    )
}

/// A shard with a log in a directory of its own.
fn shard_config(label: &str, slot_offset: u64) -> NodeConfig {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let directory =
        std::env::temp_dir().join(format!("wal-open-{label}-{}-{nonce}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    NodeConfig {
        index_path: Some(directory.join("shard.vector")),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        wal: true,
        slot_offset,
        vector_embedding: crate::harness::test_embedding(DIM),
        ..Default::default()
    }
}

/// The fitted, empty vector index every shard here starts from.
fn fresh_index() -> VectorIndex {
    let sample = crate::harness::unit_vectors(32, DIM, 19);
    let backend = VectorIndex::fit_backend_config(EMBEDDED_TURBOVEC, DIM, 4, &sample).unwrap();
    VectorIndex::from_backend_config(DIM, &backend).unwrap()
}

/// Append rows `{prefix}0`.. with their vectors, then flush them.
fn flush_rows(node: &NodeServiceImpl, prefix: &str, rows: u64) {
    append_rows(node, prefix, rows);
    node.flush_index().unwrap();
}

/// Append rows `{prefix}0`.. with their vectors and leave them in the tail.
fn append_rows(node: &NodeServiceImpl, prefix: &str, rows: u64) {
    for i in 0..rows {
        let vector = crate::harness::unit_vectors(1, DIM, 100 + i);
        append_row(node, format!("{prefix}{i} common"), Some(vector)).unwrap();
    }
}

/// Append a document, and its vector if it has one, to the tail.
fn append_row(
    node: &NodeServiceImpl,
    text: String,
    vector: Option<Vec<f32>>,
) -> Result<(), Status> {
    append_keyed_row(node, text, vector, None)
}

/// [`append_row`] with the key the row is routed by.
fn append_keyed_row(
    node: &NodeServiceImpl,
    text: String,
    vector: Option<Vec<f32>>,
    stable_routing_key: Option<Vec<u8>>,
) -> Result<(), Status> {
    let document = MaterializedDocument {
        stable_routing_key,
        ..document_of(text, vector)
    };
    let mut guard = write_shard(&node.state);
    node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
        .map(|_| ())
}

fn document_of(text: String, vector: Option<Vec<f32>>) -> MaterializedDocument {
    let spec = body_spec();
    let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
    MaterializedDocument {
        doc: AddDocumentsRequest {
            text,
            analysis: Some(spec),
            ..Default::default()
        },
        analyzed,
        vector,
        stable_routing_key: None,
    }
}

/// What stands at a path, read without following a link.
#[derive(Debug, PartialEq)]
enum Entry {
    Missing,
    Directory,
    /// A file's length and a digest of its bytes.
    File(usize, u64),
    /// A link's target.
    Link(PathBuf),
}

fn entry_at(path: &Path) -> Entry {
    let kind = match std::fs::symlink_metadata(path) {
        Ok(found) => found.file_type(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Entry::Missing,
        Err(error) => panic!("{}: {error}", path.display()),
    };
    if kind.is_symlink() {
        Entry::Link(std::fs::read_link(path).unwrap())
    } else if kind.is_dir() {
        Entry::Directory
    } else {
        let bytes = std::fs::read(path).unwrap();
        let mut digest = std::collections::hash_map::DefaultHasher::new();
        std::hash::Hash::hash(&bytes, &mut digest);
        Entry::File(bytes.len(), std::hash::Hasher::finish(&digest))
    }
}

type ShardFiles = BTreeMap<String, Entry>;

/// Every entry under `dir`, by relative path, read without following links.
fn shard_files(dir: &Path) -> ShardFiles {
    let mut files = BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            let found = entry_at(&path);
            if found == Entry::Directory {
                pending.push(path.clone());
            }
            let name = path.strip_prefix(dir).unwrap().display().to_string();
            files.insert(name, found);
        }
    }
    files
}

/// The texts the shard serves, in label order.
fn served_texts(node: &NodeServiceImpl) -> Vec<String> {
    let guard = read_shard(&node.state);
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        panic!("a segmented shard")
    };
    (0..physical_rows(&guard))
        .filter(|&row| !guard.live_docs.is_deleted(row as usize))
        .map(|row| shard.text(row as u32).unwrap())
        .collect()
}

/// How a manifest that is there cannot be read.
#[derive(Clone, Copy, Debug)]
enum Unreadable {
    /// `segments.json` is a link to itself: every read fails, and not
    /// with "not found".
    LinkedToItself,
    /// `segments.json` is a link to a file that is not there.
    LinkedToMissingFile,
    /// The catalog root is a link to a directory that is not there.
    RootLinkedToMissingDirectory,
    /// The catalog root is a file: the read fails, and not with "not
    /// found".
    RootIsAFile,
}

/// A closed WAL shard whose manifest cannot be read, and what to hold it
/// to.
struct UnreadableShard {
    config: NodeConfig,
    /// The manifest or the catalog root, replaced as the kind says.
    replaced: PathBuf,
    /// What was put in its place.
    placed: Entry,
    /// The path a refusal names.
    named: PathBuf,
    /// Every entry of the shard's directory before the replacement.
    before: ShardFiles,
}

/// A closed WAL shard with six flushed rows and the copies a finished
/// cutover can leave, then the manifest or the catalog root moved aside and
/// replaced as `how` says.
fn shard_with_unreadable_manifest(how: Unreadable) -> UnreadableShard {
    let (config, node) = wal_shard(&format!("{how:?}"));
    flush_rows(&node, "row", 4);
    flush_rows(&node, "later", 2);
    drop(node);
    leave_leftover_copies(config.index_path.as_ref().unwrap());
    let before = shard_files(shard_dir(&config));
    let root = segments_root(config.index_path.as_ref().unwrap());
    let manifest = crate::segments::SegmentCatalog::manifest_path(&root);
    let (replaced, target, named) = match how {
        Unreadable::LinkedToItself => (manifest.clone(), Some(manifest.clone()), manifest),
        Unreadable::LinkedToMissingFile => {
            (manifest.clone(), Some(root.join("missing.json")), manifest)
        }
        Unreadable::RootLinkedToMissingDirectory => {
            (root.clone(), Some(root.with_extension("missing")), root)
        }
        Unreadable::RootIsAFile => (root, None, manifest),
    };
    std::fs::rename(&replaced, set_aside(&replaced)).unwrap();
    match target {
        Some(target) => std::os::unix::fs::symlink(target, &replaced).unwrap(),
        None => std::fs::write(&replaced, b"not a catalog").unwrap(),
    }
    let placed = entry_at(&replaced);
    UnreadableShard {
        config,
        replaced,
        placed,
        named,
        before,
    }
}

/// The copies of the manifest and the live-docs sidecar a cutover keeps for
/// its rollback, left behind as by a commit whose retire failed. Nothing
/// reads them without a marker.
fn leftover_copies(index_path: &Path) -> [PathBuf; 2] {
    [
        crate::compaction::manifest_backup_path(&segments_root(index_path)),
        crate::compaction::live_docs_backup_path(index_path),
    ]
}

fn leave_leftover_copies(index_path: &Path) {
    let [manifest_copy, sidecar_copy] = leftover_copies(index_path);
    let manifest = crate::segments::SegmentCatalog::manifest_path(&segments_root(index_path));
    std::fs::copy(manifest, manifest_copy).unwrap();
    std::fs::write(sidecar_copy, b"kept live docs").unwrap();
}

fn set_aside(path: &Path) -> PathBuf {
    path.with_extension("aside")
}

fn shard_dir(config: &NodeConfig) -> &Path {
    config.index_path.as_ref().unwrap().parent().unwrap()
}

impl UnreadableShard {
    /// The refusal names the path that could not be read, as the segment
    /// set that could not be read.
    fn assert_names_it(&self, refusal: &str) {
        let named = format!("{}: read segment set", self.named.display());
        assert!(refusal.contains(&named), "{refusal}");
    }

    /// Check that what was put in place of the manifest or root is as it
    /// was, put the original back, then check that nothing in the
    /// shard's directory changed: not the log, not a sealed segment, not
    /// the catalog or a sidecar, and no entry came or went.
    fn restore_unchanged(&self) {
        assert_eq!(
            entry_at(&self.replaced),
            self.placed,
            "what was put in place of the manifest or root is as it was"
        );
        std::fs::remove_file(&self.replaced).unwrap();
        std::fs::rename(set_aside(&self.replaced), &self.replaced).unwrap();
        assert_eq!(
            shard_files(shard_dir(&self.config)),
            self.before,
            "nothing in the shard changed"
        );
    }
}

/// A manifest that is there but cannot be read is not a catalog that has
/// published nothing. Taken for one, the open would cut the log back to a
/// tip of 0 before anything refused, and once the manifest read again a
/// compaction from that log would keep no row. The open refuses, names the
/// manifest, and leaves the catalog, the log and the leftover copies as
/// they were, so the shard serves and compacts every row once the manifest
/// reads again, and the open that then succeeds retires the copies.
fn refuses_the_open_and_keeps_the_log(how: Unreadable) {
    let shard = shard_with_unreadable_manifest(how);
    let config = shard.config.clone();
    let opened = std::panic::catch_unwind(|| NodeServiceImpl::open(config.clone(), None));
    let refusal = match opened {
        Ok(Err(refusal)) => refusal,
        Ok(Ok(node)) => panic!(
            "the open went on past a manifest it cannot read and serves {:?}",
            served_texts(&node)
        ),
        Err(_) => panic!("the open panicked instead of refusing"),
    };
    shard.assert_names_it(&refusal);
    shard.restore_unchanged();
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    for copy in leftover_copies(config.index_path.as_ref().unwrap()) {
        assert_eq!(
            entry_at(&copy),
            Entry::Missing,
            "{} is retired",
            copy.display()
        );
    }
    let mut expected: Vec<String> = (0..4).map(|i| format!("row{i} common")).collect();
    expected.extend((0..2).map(|i| format!("later{i} common")));
    assert_eq!(served_texts(&node), expected);
    // The log still holds every row: a compaction keeps them all.
    let compacted = node
        .compact_shard(&crate::pb::CompactShardRequest::default())
        .unwrap();
    assert_eq!((compacted.rows_before, compacted.rows_after), (6, 6));
    let mut served = served_texts(&node);
    served.sort();
    expected.sort();
    assert_eq!(served, expected);
    drop(node);
    remove_shard(&config);
}

/// A node built over the shard without its open has nothing to refuse
/// with: its WAL open stops on the manifest it cannot read, naming the
/// path, before it takes a tip from it and cuts the log.
fn stops_a_node_built_before_the_log(how: Unreadable) {
    let shard = shard_with_unreadable_manifest(how);
    let config = shard.config.clone();
    let stopped = std::panic::catch_unwind(|| {
        NodeServiceImpl::new(Some(fresh_index()), config.clone());
    })
    .unwrap_err();
    let message = stopped.downcast_ref::<String>().unwrap();
    shard.assert_names_it(message);
    shard.restore_unchanged();
    remove_shard(&config);
}

fn remove_shard(config: &NodeConfig) {
    std::fs::remove_dir_all(shard_dir(config)).unwrap();
}

/// Each way a manifest that is there cannot be read, through `check`, on a
/// blocking thread.
async fn for_each_unreadable(check: fn(Unreadable)) {
    for how in [
        Unreadable::LinkedToItself,
        Unreadable::LinkedToMissingFile,
        Unreadable::RootLinkedToMissingDirectory,
        Unreadable::RootIsAFile,
    ] {
        tokio::task::spawn_blocking(move || check(how))
            .await
            .unwrap_or_else(|panic| panic!("{how:?}: {panic}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_manifest_refuses_the_open_and_keeps_the_log() {
    for_each_unreadable(refuses_the_open_and_keeps_the_log).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_built_over_an_unreadable_manifest_stops_before_the_log() {
    for_each_unreadable(stops_a_node_built_before_the_log).await;
}
