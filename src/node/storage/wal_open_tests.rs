//! Opening a WAL shard whose segment-set manifest is on disk but cannot be
//! read: the open refuses and changes nothing, instead of reading the
//! catalog as empty and cutting the log back to a tip of 0.

use std::collections::BTreeMap;

use super::*;
use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::pb::AddDocumentsRequest;
use crate::vector::EMBEDDED_TURBOVEC;

const DIM: usize = 64;

/// A WAL shard over a fresh catalog in its own directory.
fn wal_shard(label: &str) -> (NodeConfig, NodeServiceImpl) {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let directory =
        std::env::temp_dir().join(format!("wal-open-{label}-{}-{nonce}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let config = NodeConfig {
        index_path: Some(directory.join("shard.vector")),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        wal: true,
        ..Default::default()
    };
    (
        config.clone(),
        NodeServiceImpl::new(Some(fresh_index()), config),
    )
}

/// The fitted, empty vector index every shard here starts from.
fn fresh_index() -> VectorIndex {
    let sample = crate::harness::unit_vectors(32, DIM, 19);
    let backend = VectorIndex::fit_backend_config(EMBEDDED_TURBOVEC, DIM, 4, &sample).unwrap();
    VectorIndex::from_backend_config(DIM, &backend).unwrap()
}

/// Append rows `{prefix}0`.. with their vectors, then flush them.
fn flush_rows(node: &NodeServiceImpl, prefix: &str, rows: u64) {
    let spec = body_spec();
    for i in 0..rows {
        let text = format!("{prefix}{i} common");
        let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
        let document = MaterializedDocument {
            doc: AddDocumentsRequest {
                text,
                analysis: Some(spec.clone()),
                ..Default::default()
            },
            analyzed,
            vector: Some(crate::harness::unit_vectors(1, DIM, 100 + i)),
            stable_routing_key: None,
        };
        let mut guard = write_shard(&node.state);
        node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
            .unwrap();
    }
    node.flush_index().unwrap();
}

/// Every file under `dir`, by relative path, with its length and a digest
/// of its bytes.
fn log_files(dir: &Path) -> BTreeMap<String, (usize, u64)> {
    let mut files = BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                let name = path.strip_prefix(dir).unwrap().display().to_string();
                let bytes = std::fs::read(&path).unwrap();
                let mut digest = std::collections::hash_map::DefaultHasher::new();
                std::hash::Hash::hash(&bytes, &mut digest);
                let digest = std::hash::Hasher::finish(&digest);
                files.insert(name, (bytes.len(), digest));
            }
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

/// A closed WAL shard with six flushed rows whose manifest was moved aside
/// and replaced by a link to itself or, when `dangling`, to a file that is
/// not there: either way a manifest that is there but cannot be read.
/// Returns its configuration and the manifest's path.
fn shard_with_unreadable_manifest(label: &str, dangling: bool) -> (NodeConfig, PathBuf) {
    let (config, node) = wal_shard(label);
    flush_rows(&node, "row", 4);
    flush_rows(&node, "later", 2);
    drop(node);
    let index_path = config.index_path.as_ref().unwrap();
    let manifest = crate::segments::SegmentCatalog::manifest_path(&segments_root(index_path));
    std::fs::rename(&manifest, set_aside(&manifest)).unwrap();
    let target = match dangling {
        true => manifest.with_extension("json.missing"),
        false => manifest.clone(),
    };
    std::os::unix::fs::symlink(target, &manifest).unwrap();
    (config, manifest)
}

fn set_aside(manifest: &Path) -> PathBuf {
    manifest.with_extension("json.aside")
}

/// A manifest that is there but cannot be read is not a catalog that has
/// published nothing. Taken for one, the open would cut the log back to a
/// tip of 0 before anything refused, and once the manifest read again a
/// compaction from that log would keep no row. The open refuses, names the
/// manifest, and leaves the catalog and the log as they were, so the shard
/// serves and compacts every row once the manifest reads again.
fn refuses_the_open_and_keeps_the_log(config: &NodeConfig, manifest: &Path) {
    let wal_dir = crate::wal::wal_dir(config.index_path.as_ref().unwrap());
    let log = log_files(&wal_dir);
    let opened = std::panic::catch_unwind(|| NodeServiceImpl::open(config.clone(), None));
    let refusal = match opened {
        Ok(Err(refusal)) => refusal,
        Ok(Ok(node)) => panic!(
            "the open went on past a manifest it cannot read and serves {:?}",
            served_texts(&node)
        ),
        Err(_) => panic!("the open panicked instead of refusing"),
    };
    assert_eq!(log_files(&wal_dir), log, "a refused open changes no log");
    assert!(
        refusal.contains(&manifest.display().to_string()),
        "{refusal}"
    );

    std::fs::remove_file(manifest).unwrap();
    std::fs::rename(set_aside(manifest), manifest).unwrap();
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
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
}

fn remove_shard(config: &NodeConfig) {
    let index_path = config.index_path.as_ref().unwrap();
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_manifest_linked_to_itself_refuses_the_open_and_keeps_the_log() {
    tokio::task::spawn_blocking(|| {
        let (config, manifest) = shard_with_unreadable_manifest("self-link", false);
        refuses_the_open_and_keeps_the_log(&config, &manifest);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A link whose target is missing is a manifest that is there all the
/// same, not a path with nothing at it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_manifest_linked_to_a_missing_file_refuses_the_open_and_keeps_the_log() {
    tokio::task::spawn_blocking(|| {
        let (config, manifest) = shard_with_unreadable_manifest("dangling-link", true);
        refuses_the_open_and_keeps_the_log(&config, &manifest);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A node built over the shard without its open has nothing to refuse
/// with: its WAL open stops on the manifest it cannot read, naming it,
/// before it takes a tip from it and cuts the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_built_over_an_unreadable_manifest_stops_before_the_log() {
    tokio::task::spawn_blocking(|| {
        let (config, manifest) = shard_with_unreadable_manifest("new-node", false);
        let wal_dir = crate::wal::wal_dir(config.index_path.as_ref().unwrap());
        let log = log_files(&wal_dir);
        let stopped = std::panic::catch_unwind(|| {
            NodeServiceImpl::new(Some(fresh_index()), config.clone());
        })
        .unwrap_err();
        let message = stopped.downcast_ref::<String>().unwrap();
        assert!(
            message.contains(&manifest.display().to_string()),
            "{message}"
        );
        assert_eq!(log_files(&wal_dir), log, "a node that stops changes no log");
        remove_shard(&config);
    })
    .await
    .unwrap();
}
