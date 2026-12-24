//! Opening a bound shard without rows over a log that holds no binding, as
//! a split leaves its empty child and a snapshot its receiver: the open
//! logs the catalog's binding, durably and as its last word on the shard.

use prost::Message;

use super::wal_clock::replayable_log;
use super::*;
use crate::exact_vectors::ExactVectorStore;
use crate::pb::wal::wal_record::Op;
use crate::postings::StoredBinding;
use crate::segments::SegmentCatalog;
use crate::wal::{WalWriter, FAIL_MARKER_SYNC};

fn binding() -> StoredBinding {
    bound_vectors().0
}

/// A binding, and the width its vector field declares.
fn bound_vectors() -> (StoredBinding, usize) {
    let plan = crate::mapping::derive_plan(
        include_bytes!("../../../tests/fixtures/vector-binding/descriptor.bin"),
        "vector_binding.Named",
    )
    .unwrap();
    let embedding = crate::pb::VectorEmbedding::dot_product("test-model", plan.dim);
    let binding = StoredBinding {
        plan_fingerprint: plan.fingerprint,
        body_path: "body".into(),
        vector_binding: crate::mapped_vector::bind(&plan.vector_binding.unwrap(), Some(&embedding))
            .unwrap()
            .encode_to_vec(),
        ..Default::default()
    };
    (binding, plan.dim as usize)
}

/// What the shard's log holds before the open.
#[derive(Clone, Copy, Debug)]
enum Log {
    /// There is none: a split's empty child.
    Missing,
    /// The start a snapshot install gives it.
    Installed,
}

/// A closed bound shard without rows.
fn bound_shard(label: &str, log: Log) -> NodeConfig {
    let (config, node) = wal_shard(&format!("bind-{label}-{log:?}"));
    drop(node);
    let index_path = config.index_path.as_ref().unwrap();
    let wal_dir = crate::wal::wal_dir(index_path);
    std::fs::remove_dir_all(&wal_dir).unwrap();
    SegmentCatalog::open(segments_root(index_path))
        .unwrap()
        .publish_binding(&binding())
        .unwrap();
    if let Log::Installed = log {
        let mut log = WalWriter::create(&wal_dir, wal_manifest(None, &config, 1, (0, 0))).unwrap();
        log.append(Op::Snapshot(Default::default())).unwrap();
        log.append(Op::Flush(Default::default())).unwrap();
        log.flush().unwrap();
    }
    config
}

fn markers_file(config: &NodeConfig) -> PathBuf {
    let wal_dir = crate::wal::wal_dir(config.index_path.as_ref().unwrap());
    crate::wal::markers_path(&crate::wal::latest_gen(&wal_dir).unwrap().unwrap().1)
}

/// Check what the open node left on disk: every clock up to its watermark,
/// the binding among them, once, and nothing still to sync.
fn assert_logged_once(config: &NodeConfig, node: &NodeServiceImpl, at: &str) {
    {
        let guard = read_shard(&node.state);
        let wal = guard.wal.as_ref().unwrap();
        assert!(!wal.is_dirty(), "{at}: the open left a record to sync");
        assert_eq!(wal.durable_clock(), wal.high_watermark(), "{at}");
    }
    let log = replayable_log(config, node);
    let binds = log.iter().filter(|op| matches!(op, Op::Bind(_))).count();
    assert_eq!(binds, 1, "{at}: {log:?}");
    let generation = markers_file(config).parent().unwrap().to_path_buf();
    let logged = crate::reshard::read_generation_binding(&generation).unwrap();
    assert_eq!(logged, Some(binding()), "{at}");
}

fn open(config: &NodeConfig) -> NodeServiceImpl {
    NodeServiceImpl::open(config.clone(), None).unwrap()
}

fn refusal_of(config: &NodeConfig) -> String {
    match NodeServiceImpl::open(config.clone(), None) {
        Ok(_) => panic!("the open went on"),
        Err(refusal) => refusal,
    }
}

#[test]
fn the_binding_is_durable_in_the_log_once_the_open_returns() {
    for log in [Log::Missing, Log::Installed] {
        let config = bound_shard("durable", log);
        let node = open(&config);
        assert_logged_once(&config, &node, &format!("{log:?}"));
        drop(node);
        assert_logged_once(&config, &open(&config), &format!("{log:?}, reopened"));
        remove_shard(&config);
    }
}

/// A crash can stop the append at any byte. Whatever part of it is on disk,
/// the next open ends with the binding in the log, once.
#[test]
fn an_append_cut_short_by_a_crash_is_made_good_by_the_next_open() {
    for log in [Log::Missing, Log::Installed] {
        let config = bound_shard("crash", log);
        let before = match log {
            Log::Missing => 0,
            Log::Installed => std::fs::read(markers_file(&config)).unwrap().len(),
        };
        drop(open(&config));
        let markers = markers_file(&config);
        let whole = std::fs::read(&markers).unwrap();
        assert!(whole.len() > before, "{log:?}: the open logged nothing");
        for reached in before..=whole.len() {
            std::fs::write(&markers, &whole[..reached]).unwrap();
            let at = format!("{log:?}, {reached} of {} bytes", whole.len());
            assert_logged_once(&config, &open(&config), &at);
            assert_eq!(std::fs::read(&markers).unwrap(), whole, "{at}");
        }
        remove_shard(&config);
    }
}

/// Both sidecars pass the checks ahead of the log and are refused after it:
/// the first by its row count, the second by its width.
#[test]
fn a_refused_open_logs_no_binding() {
    let width = bound_vectors().1;
    let one_row = ExactVectorStore::from_values(width, vec![0.5; width]).unwrap();
    let too_wide = ExactVectorStore::empty(Some(2 * width));
    let sidecars = [
        (one_row, "row count does not match"),
        (too_wide, "vector shape disagrees"),
    ];
    for (sidecar, reason) in sidecars {
        for log in [Log::Missing, Log::Installed] {
            let config = bound_shard("refused", log);
            let path = exact_vector_sidecar_path(config.index_path.as_ref().unwrap());
            sidecar.write(&path).unwrap();
            let before = shard_files(shard_dir(&config));
            let refusal = refusal_of(&config);
            assert!(refusal.contains(reason), "{refusal}");
            match log {
                Log::Missing => {
                    let logged = std::fs::read(markers_file(&config)).unwrap();
                    assert!(logged.is_empty(), "{reason}: {} bytes", logged.len());
                }
                Log::Installed => {
                    assert_eq!(shard_files(shard_dir(&config)), before, "{reason}")
                }
            }
            std::fs::remove_file(&path).unwrap();
            assert_logged_once(&config, &open(&config), reason);
            remove_shard(&config);
        }
    }
}

/// A shard served without its binding in the log would pass an unbound
/// child on when it splits, so the open refuses. It keeps the log for the
/// next open, and the copies only a finished open retires.
#[test]
fn an_open_that_cannot_log_the_binding_refuses() {
    for log in [Log::Missing, Log::Installed] {
        let config = bound_shard("failed-sync", log);
        let index_path = config.index_path.clone().unwrap();
        leave_leftover_copies(&index_path);
        FAIL_MARKER_SYNC.with(|fail| fail.set(true));
        let refusal = refusal_of(&config);
        let generation = markers_file(&config).parent().unwrap().to_path_buf();
        assert!(
            refusal.contains("injected marker sync failure")
                && refusal.contains(&generation.display().to_string()),
            "{refusal}"
        );
        for copy in leftover_copies(&index_path) {
            assert_ne!(entry_at(&copy), Entry::Missing, "{}", copy.display());
        }
        assert_logged_once(&config, &open(&config), &format!("{log:?}"));
        remove_shard(&config);
    }
}

/// A log opened over rows records that it lacks them, and nothing replays
/// it from the start. A binding after those rows would be no durable point.
#[test]
fn a_new_log_over_rows_takes_no_binding() {
    let (config, node) = wal_shard("bind-over-rows");
    NodeServiceImpl::apply_binding_locked(&mut write_shard(&node.state), {
        StoredBinding {
            plan_fingerprint: "a".repeat(64),
            body_path: "body".into(),
            ..Default::default()
        }
    })
    .unwrap();
    flush_rows(&node, "row", 2);
    drop(node);
    let wal_dir = crate::wal::wal_dir(config.index_path.as_ref().unwrap());
    std::fs::remove_dir_all(&wal_dir).unwrap();
    let node = open(&config);
    assert!(read_shard(&node.state).mapped_binding.is_some());
    assert_eq!(replayable_log(&config, &node), vec![]);
    drop(node);
    remove_shard(&config);
}

/// The receiver's log starts over with the installed image. Without rows
/// that log counts as the shard's whole history from its first record on.
#[test]
fn a_snapshot_without_rows_starts_its_log_with_the_binding() {
    let source = bound_shard("snapshot-source", Log::Missing);
    let copy = shard_dir(&source).join("copy");
    let export = open(&source).export_snapshot_blocking(&copy).unwrap();
    let manifest = RepositoryManifest::from_pb(&export.manifest.unwrap()).unwrap();
    let (receiver, node) = wal_shard("bind-snapshot-receiver");
    node.install_staged_repository(&copy, &manifest).unwrap();
    assert_logged_once(&receiver, &node, "installed");
    drop(node);

    let markers = markers_file(&receiver);
    let whole = std::fs::read(&markers).unwrap();
    for reached in 0..=whole.len() {
        std::fs::write(&markers, &whole[..reached]).unwrap();
        let at = format!("{reached} of {} bytes", whole.len());
        assert_logged_once(&receiver, &open(&receiver), &at);
    }
    remove_shard(&receiver);
    remove_shard(&source);
}
