//! The first calibration and the first vector of a shard of documents alone,
//! while a flush or a compaction works on its rows.

use std::sync::mpsc::channel;
use std::sync::TryLockError;

use super::wal_fence::{fail_a_seal_at, next_segment_dir};
use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::harness::{embedded_backend_request, fit_calibration, unit_vectors};
use crate::pb::CompactShardRequest;

const ROWS: u64 = 3;

fn calibration() -> ConfigureVectorBackendRequest {
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    embedded_backend_request(DIM, 4, &shift, &scale)
}

/// Documents without vectors in the tail of a shard.
fn documents_alone(label: &str, calibrated: bool) -> (NodeConfig, NodeServiceImpl) {
    let config = shard_config(label, 0);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    if calibrated {
        node.apply_backend_config(calibration()).unwrap();
    }
    for i in 0..ROWS {
        append_row(&node, format!("document{i}"), None).unwrap();
    }
    (config, node)
}

/// The documents and the vector places a flush reports.
fn flushed(node: &NodeServiceImpl) -> (u64, u64) {
    let flushed = node.flush_index().unwrap();
    (flushed.num_documents, flushed.num_vectors)
}

/// The shard takes its calibration, flushes under it, and has it after a
/// restart.
fn assert_can_be_calibrated(config: &NodeConfig, node: NodeServiceImpl) {
    assert!(!node.apply_backend_config(calibration()).unwrap());
    assert_eq!(flushed(&node), (ROWS, ROWS));
    append_row(&node, "one more".to_string(), None).unwrap();
    assert_eq!(flushed(&node), (ROWS + 1, ROWS + 1));
    drop(node);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(flushed(&node), (ROWS + 1, ROWS + 1));
    drop(node);
    remove_shard(config);
}

/// A flush holds the lock of the seals from the moment it takes rows out of
/// the tail until they are in a segment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_calibration_waits_for_a_flush_that_is_writing() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = documents_alone("calibration-flush", false);
        let path = config.index_path.clone().unwrap();
        install_at(Point::Calibrating, path, |node| {
            match node.seal_lock.try_lock() {
                Err(TryLockError::WouldBlock) => Ok(()),
                _ => Err("a flush can take rows out of the tail now".to_string()),
            }
        });
        assert!(!node.apply_backend_config(calibration()).unwrap());
        assert_eq!(flushed(&node), (ROWS, ROWS));
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// The rows that a flush took out of the tail and could not seal are in no
/// segment. The next flush seals them, under the calibration that came since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_calibration_covers_the_rows_of_a_failed_flush() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = documents_alone("calibration-failed-flush", false);
        fail_a_seal_at(&next_segment_dir(&config, &node), &node);
        assert_can_be_calibrated(&config, node);
    })
    .await
    .unwrap();
}

/// A compaction rewrites the log under the calibration that the shard had at
/// its start, and the rewritten log and rows take the place of the shard's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_calibration_is_not_lost_to_a_compaction() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = documents_alone("calibration-compaction", false);
        assert_eq!(flushed(&node), (ROWS, 0));
        let (tell, answers) = channel();
        let path = config.index_path.clone().unwrap();
        install_at(Point::LiveWalSyncing, path, move |node| {
            let answer = node.apply_backend_config(calibration());
            tell.send(answer).map_err(|error| error.to_string())
        });
        let compacted = node.compact_shard(&CompactShardRequest::default());
        let calibrated = read_shard(&node.state).index.is_some();
        let answer = answers.recv().unwrap();
        assert_eq!(calibrated, answer.is_ok(), "{answer:?}, {compacted:?}");
        let refused = answer.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(refused.message().contains("compaction"), "{refused}");
        assert_can_be_calibrated(&config, node);
    })
    .await
    .unwrap();
}

/// A vector seals with its document, and the documents that a flush took
/// have none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_comes_too_late_for_rows_that_a_flush_took() {
    tokio::task::spawn_blocking(|| {
        for calibrated in [false, true] {
            let (config, node) = documents_alone("late-vector-flush", calibrated);
            let assert_refuses_vectors = |when: &str| {
                let vector = unit_vectors(1, DIM, 3);
                let alone = AddVectorsRequest::vectors_only(vector.clone(), DIM as u32, "");
                let alone = node.apply_batch(alone, None).map(|_| ());
                let mapped = append_row(&node, "a mapped row".to_string(), Some(vector));
                for (path, answer) in [("AddVectors", alone), ("IngestMapped", mapped)] {
                    let refused = answer.unwrap_err();
                    let named = refused.message().starts_with("3 rows are sealed");
                    assert!(named, "{path} {when}, {calibrated}: {refused}");
                }
                assert_eq!(read_shard(&node.state).index.is_some(), calibrated);
            };
            fail_a_seal_at(&next_segment_dir(&config, &node), &node);
            assert_refuses_vectors("while the rows are in no segment");
            assert_eq!(flushed(&node).0, ROWS);
            assert_refuses_vectors("after the next flush");
            drop(node);
            remove_shard(&config);
        }
    })
    .await
    .unwrap();
}
