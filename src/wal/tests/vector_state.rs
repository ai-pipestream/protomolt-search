//! When a log can still say how its vectors are stored.

use super::*;
use crate::vector::VectorBackendConfig;

fn state(payload: u8) -> VectorBackendConfig {
    VectorBackendConfig {
        backend_kind: "provider".to_string(),
        config_format: "state/1".to_string(),
        payload: vec![payload],
    }
}

/// A log as a shard without a vector index starts it.
fn unsettled() -> WalManifest {
    WalManifest {
        dim: 0,
        vector_backend: "provider".to_string(),
        ..manifest(4)
    }
}

fn document(first_id: u64) -> wal_record::Op {
    wal_record::Op::AddDocuments(LoggedAddDocuments {
        first_id,
        ..Default::default()
    })
}

fn vector(first_id: u64) -> wal_record::Op {
    wal_record::Op::AddVectors(LoggedAddVectors {
        first_id,
        batch: Some(AddVectorsRequest::vectors_only(vec![0.5; 8], 8, "")),
        ..Default::default()
    })
}

/// The dimension and the state on disk.
fn on_disk(writer: &WalWriter) -> (u32, Option<VectorBackendConfig>) {
    let manifest = read_manifest(writer.dir()).unwrap();
    (manifest.dim, manifest.backend_config().ok())
}

fn resumed(mut writer: WalWriter) -> WalWriter {
    writer.flush().unwrap();
    let generation = writer.dir().to_path_buf();
    drop(writer);
    let manifest = read_manifest(&generation).unwrap();
    WalWriter::resume(&generation, manifest).unwrap()
}

#[test]
fn the_state_can_change_until_the_first_vector() {
    for restart in [false, true] {
        let dir = tempdir("vector_state");
        let mut writer = WalWriter::create(&dir, unsettled()).unwrap();
        writer.append(document(0)).unwrap();
        for (dim, payload) in [(8, 1), (8, 2), (16, 2)] {
            assert!(writer.settle_vector_state(dim, &state(payload)).unwrap());
            assert_eq!(on_disk(&writer), (dim, Some(state(payload))));
            if restart {
                writer = resumed(writer);
            }
        }
        writer.append(vector(0)).unwrap();
        if restart {
            writer = resumed(writer);
        }
        assert!(writer.settle_vector_state(16, &state(2)).unwrap());
        for (dim, payload) in [(16, 3), (8, 2)] {
            assert!(!writer.settle_vector_state(dim, &state(payload)).unwrap());
            assert_eq!(on_disk(&writer), (16, Some(state(2))), "restart {restart}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// An earlier build could log vectors and leave the state out.
#[test]
fn a_log_with_vectors_and_no_state_takes_one() {
    for half in [
        unsettled(),
        WalManifest {
            dim: 8,
            ..unsettled()
        },
    ] {
        let dir = tempdir("vector_state_missing");
        let mut writer = WalWriter::create(&dir, half).unwrap();
        writer.append(vector(0)).unwrap();
        assert!(writer.settle_vector_state(8, &state(1)).unwrap());
        assert_eq!(on_disk(&writer), (8, Some(state(1))));
        assert!(!writer.settle_vector_state(8, &state(2)).unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Vectors that the generation started over are not in its files.
#[test]
fn vectors_from_before_the_log_stand_under_its_state() {
    let dir = tempdir("vector_state_before");
    let mut started_over = unsettled();
    started_over.preexisting_vectors = 3;
    let mut writer = WalWriter::create(&dir, started_over).unwrap();
    assert!(writer.settle_vector_state(8, &state(1)).unwrap());
    assert!(!writer.settle_vector_state(8, &state(2)).unwrap());
    assert_eq!(on_disk(&writer), (8, Some(state(1))));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_state_that_is_not_written_is_not_taken() {
    let dir = tempdir("vector_state_unwritten");
    let mut writer = WalWriter::create(&dir, unsettled()).unwrap();
    let path = manifest_path(writer.dir());
    let away = dir.join("away");
    std::fs::rename(&path, &away).unwrap();
    std::fs::create_dir(&path).unwrap();
    writer.settle_vector_state(8, &state(1)).unwrap_err();
    assert_eq!(writer.manifest().dim, 0);
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&away, &path).unwrap();
    assert!(writer.settle_vector_state(8, &state(1)).unwrap());
    assert_eq!(on_disk(&writer), (8, Some(state(1))));
    std::fs::remove_dir_all(&dir).unwrap();
}
