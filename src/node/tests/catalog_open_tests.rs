//! Startup distinguishes an absent catalog from a failed manifest lookup.

use super::*;
use crate::segments::SegmentCatalog;
use std::{collections::BTreeMap, fs};

/// Capture file names and contents so a refused open cannot silently rewrite the shard.
fn files_under(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for item in fs::read_dir(dir).unwrap() {
            let entry = item.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                dirs.push(path);
            } else {
                files.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    fs::read(path).unwrap(),
                );
            }
        }
    }
    files
}

#[test]
fn failed_catalog_lookup_refuses_startup_and_preserves_sealed_shard() {
    let dir = std::env::temp_dir().join(format!("catalog-open-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let index = dir.join("shard");
    let root = segments_root(&index);
    let config = NodeConfig {
        index_path: Some(index.clone()),
        wal: true,
        ..Default::default()
    };

    assert!(SegmentCatalog::read_manifest(&root).unwrap().is_none());
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    node.apply_backend_config(crate::harness::embedded_backend_request(
        8, 4, &[0.0; 8], &[1.0; 8],
    ))
    .unwrap();
    node.apply_batch(
        AddVectorsRequest {
            materialized_rows: Vec::new(),
            dim: 8,
            vectors: vec![0.25; 8],
        },
        None,
    )
    .unwrap();
    node.flush_index().unwrap();
    drop(node);
    assert_eq!(
        SegmentCatalog::read_manifest(&root)
            .unwrap()
            .unwrap()
            .segments[0]
            .rows,
        1
    );
    let sealed = files_under(&dir);
    assert!(!files_under(&crate::wal::wal_dir(&index)).is_empty());

    // Keep the sealed catalog intact while a non-directory temporarily occupies its path.
    let parked = dir.join("parked");
    fs::rename(&root, &parked).unwrap();
    fs::write(&root, b"unavailable").unwrap();
    let cause = fs::read(SegmentCatalog::manifest_path(&root)).unwrap_err();
    assert_ne!(cause.kind(), std::io::ErrorKind::NotFound);
    let expected = format!(
        "{}: read segment set: {cause}",
        SegmentCatalog::manifest_path(&root).display()
    );
    assert_eq!(
        NodeServiceImpl::open(config.clone(), None).err().unwrap(),
        expected
    );
    assert_eq!(
        crate::segments::OpenedSegmentSet::open(&root)
            .err()
            .unwrap(),
        expected
    );
    assert_eq!(fs::read(&root).unwrap(), b"unavailable");
    fs::remove_file(&root).unwrap();
    fs::rename(parked, &root).unwrap();
    assert_eq!(files_under(&dir), sealed);

    let reopened = NodeServiceImpl::open(config, None).unwrap();
    assert_eq!(read_shard(&reopened.state).index.as_ref().unwrap().len(), 1);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}
