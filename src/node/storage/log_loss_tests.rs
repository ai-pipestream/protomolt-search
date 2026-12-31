//! A shard whose log is gone goes on in the next one, which names the lost one only as far
//! as the shard's files show its records.

use std::collections::BTreeMap;

use super::log_trouble::{append_text, delete, loses_records, vectors};
use super::wal_clock::{compacts_to_what_it_serves, replayable_log};
use super::*;
use crate::node::storage::log_healing::look_after;
use crate::pb::wal::wal_record::Op;
use crate::wal::faults::{self, Step};
use crate::wal::{newest_gen, AfterLoss, EarlierLog, WalManifest};

#[path = "log_loss_random_tests.rs"]
mod random;

fn logs_of(config: &NodeConfig) -> PathBuf {
    crate::wal::wal_dir(config.index_path.as_ref().unwrap())
}

/// Do what older versions did after a write to the log had failed: rename its folder, and
/// go on without one. Returns the folder.
fn give_up(config: &NodeConfig, node: &NodeServiceImpl) -> PathBuf {
    let log = write_shard(&node.state).wal.take().expect("a log");
    let folder = log.dir().to_path_buf();
    drop(log);
    let mut lost = folder.clone().into_os_string();
    lost.push(".broken");
    std::fs::rename(&folder, &lost).unwrap();
    crate::wal::newest_gen(&logs_of(config)).unwrap();
    lost.into()
}

fn reopen(config: &NodeConfig, node: NodeServiceImpl) -> NodeServiceImpl {
    drop(node);
    NodeServiceImpl::open(config.clone(), None).unwrap()
}

fn log_of(node: &NodeServiceImpl) -> WalManifest {
    read_shard(&node.state)
        .wal
        .as_ref()
        .unwrap()
        .manifest()
        .clone()
}

/// Up to which clock the shard's log claims to have log `log_id`.
fn claims(node: &NodeServiceImpl, log_id: &str) -> Option<u64> {
    let logs = log_of(node).passed_through().into_iter();
    logs.filter(|log| log.log_id == log_id)
        .map(|log| log.end_clock)
        .max()
}

fn high_watermark(node: &NodeServiceImpl) -> u64 {
    read_shard(&node.state)
        .wal
        .as_ref()
        .unwrap()
        .high_watermark()
}

/// The bytes of every file below `dir`.
fn files_in(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        match path.is_dir() {
            true => files.extend(files_in(&path)),
            false => drop(files.insert(path.clone(), std::fs::read(&path).unwrap())),
        }
    }
    files
}

/// Everything the log had is in the shard's files, and the shard has taken more since. The
/// next log has all of the lost one, and the name of the shard.
#[test]
fn a_shard_that_kept_every_row_says_so() {
    let (config, node) = wal_shard("loss-whole");
    flush_rows(&node, "row", 4);
    delete(&node, &[1]).unwrap();
    let (before, end) = (log_of(&node), high_watermark(&node));
    let lost = give_up(&config, &node);
    let files = files_in(&lost);
    flush_rows(&node, "unlogged", 2);
    let served = served_texts(&node);
    let node = reopen(&config, node);
    let log = log_of(&node);
    assert_eq!(log.generation, 1);
    assert_eq!(log.first_log_id, before.log_id);
    assert_eq!(claims(&node, &before.log_id), Some(end));
    let loss = AfterLoss {
        folder: "gen-000000.broken".into(),
        log_id: before.log_id,
        shown_through: end,
        is_whole: true,
    };
    assert_eq!(log.after_loss, Some(loss));
    assert_eq!(files_in(&lost), files, "the lost log stays as it was");
    assert_eq!(served_texts(&node), served);

    append_text(&node, "after").unwrap();
    node.flush_index().unwrap();
    let node = reopen(&config, node);
    assert_eq!(log_of(&node).generation, 1, "one loss is one new log");
    assert_eq!(served_texts(&node).len(), 6);
    drop(node);
    remove_shard(&config);
}

/// A delete that no flush has confirmed is lost with the log, like a row. The claim ends
/// before it, so a copy keeps it.
#[test]
fn a_delete_that_only_the_lost_log_has_ends_the_claim() {
    let (config, node) = wal_shard("loss-delete");
    flush_rows(&node, "row", 4);
    let (before, end) = (log_of(&node), high_watermark(&node));
    delete(&node, &[1]).unwrap();
    give_up(&config, &node);
    let node = reopen(&config, node);
    assert_eq!(claims(&node, &before.log_id), Some(end));
    assert_eq!(served_texts(&node).len(), 4);
    drop(node);
    remove_shard(&config);
}

/// The lost log adds a row and deletes it. The client sends the same row again to the shard
/// without a log, and a flush confirms it. The old delete doesn't mean that one.
#[test]
fn a_row_that_was_sent_again_is_not_deleted_again() {
    let (config, node) = wal_shard("loss-again");
    flush_rows(&node, "row", 5);
    append_rows(&node, "again", 1);
    delete(&node, &[5]).unwrap();
    give_up(&config, &node);
    let without_log = NodeConfig {
        wal: false,
        ..config.clone()
    };
    let node = reopen(&without_log, node);
    append_rows(&node, "again", 1);
    node.flush_index().unwrap();
    let node = reopen(&config, node);
    assert_eq!(served_texts(&node).len(), 6);
    drop(node);
    remove_shard(&config);
}

/// Rows of the lost log that no flush had sealed are gone. The next log ends its claim
/// before them, and doesn't take the shard's name: a copy may have them.
#[test]
fn a_shard_that_lacks_rows_claims_none_of_them() {
    let (config, node) = wal_shard("loss-part");
    flush_rows(&node, "row", 3);
    let (before, sealed) = (log_of(&node), high_watermark(&node));
    append_rows(&node, "unsealed", 2);
    delete(&node, &[0]).unwrap();
    give_up(&config, &node);
    let node = reopen(&config, node);
    assert_eq!(claims(&node, &before.log_id), Some(sealed));
    assert_eq!(log_of(&node).first_log_id, "");
    assert_eq!(served_texts(&node).len(), 3);
    drop(node);
    remove_shard(&config);
}

/// Other rows under the numbers of the lost ones are not the lost ones.
#[test]
fn other_rows_under_the_same_numbers_are_told_apart() {
    for other in [
        "text", "vector", "column", "lineage", "identity", "source", "chunk",
    ] {
        let mut config = shard_config("loss-other", 0);
        config.integer_fields = vec!["n".into()];
        let node = NodeServiceImpl::new(Some(fresh_index()), config.clone());
        flush_rows(&node, "row", 2);
        let (before, sealed) = (log_of(&node), high_watermark(&node));
        append_with(&node, 7, |_| ()).unwrap();
        // The row in the log is one, and the one in the shard's files another.
        let log = write_shard(&node.state).wal.take().unwrap();
        let folder = log.dir().to_path_buf();
        drop((log, node));
        let aside = folder.with_file_name("aside");
        std::fs::rename(&folder, &aside).unwrap();
        config.wal = false;
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        match other {
            "vector" => append_with(&node, 8, |_| ()),
            _ => append_with(&node, 7, |document| change(document, other)),
        }
        .unwrap();
        node.flush_index().unwrap();
        std::fs::rename(&aside, folder.with_file_name("gen-000000.broken")).unwrap();
        config.wal = true;
        let node = reopen(&config, node);
        let claimed = claims(&node, &before.log_id).unwrap();
        // The document comes before its vector.
        let shown = sealed + u64::from(other == "vector");
        assert_eq!(claimed, shown, "{other}");
        assert!(!log_of(&node).after_loss.unwrap().is_whole);
        drop(node);
        remove_shard(&config);
    }
}

fn change(document: &mut AddDocumentsRequest, part: &str) {
    match part {
        "text" => document.text = "other".into(),
        "column" => document.integers[0].value += 1,
        "lineage" => document.lineage.as_mut().unwrap().span_end += 1,
        "identity" => document.identity.as_mut().unwrap().version += 1,
        "source" => document.original_source.as_mut().unwrap().payload.push(1),
        "chunk" => {
            document.source_chunk_ordinal = Some(1);
            document.identity.as_mut().unwrap().chunk_ordinal = Some(1);
        }
        _ => unreachable!("{part}"),
    }
}

/// Append a document with a source and the rest that a mapped one has, after `change`.
fn append_with(
    node: &NodeServiceImpl,
    vector: u64,
    change: impl FnOnce(&mut AddDocumentsRequest),
) -> Result<(), Status> {
    let mut document = document_of("last".into(), None);
    document.vector = Some(crate::harness::unit_vectors(1, DIM, vector));
    let doc = &mut document.doc;
    doc.integers.push(crate::pb::IntegerValue {
        field: "n".into(),
        value: 1,
    });
    doc.lineage = Some(crate::pb::DocLineage {
        parent_id: 3,
        group_id: 4,
        span_start: 0,
        span_end: 4,
    });
    doc.original_source = Some(crate::pb::ProtobufSource {
        descriptor_set: b"descriptor".to_vec(),
        message_type: "example.Record".into(),
        payload: vec![8, 1],
    });
    doc.source_chunk_ordinal = Some(0);
    doc.identity = Some(crate::pb::DocumentIdentity {
        document_key: b"key".to_vec(),
        version: 1,
        chunk_ordinal: Some(0),
    });
    change(doc);
    let mut guard = write_shard(&node.state);
    node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
        .map(drop)
}

/// After a compaction the older generation is there still. It isn't the shard's log
/// once the newer one is lost, for an open as little as for a reshard. Rows that are older
/// than the lost log can't be told apart, so nothing of it is claimed.
#[test]
fn an_older_log_is_not_gone_on_in() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _inside = runtime.enter();
    let (config, node) = wal_shard("loss-older");
    flush_rows(&node, "row", 4);
    let first = log_of(&node);
    compacts_to_what_it_serves(&node);
    append_rows(&node, "later", 2);
    node.flush_index().unwrap();
    let second = log_of(&node);
    assert_eq!(second.generation, 1);
    let lost = give_up(&config, &node);
    append_text(&node, "unlogged").unwrap();
    node.flush_index().unwrap();

    let logs = logs_of(&config);
    for path in [&lost, &logs] {
        let refusal = crate::reshard::resolve_gen(path).unwrap_err();
        assert!(refusal.contains("gen-000001.broken"), "{refusal}");
    }
    let older = files_in(&crate::wal::gen_dir(&logs, 0));
    let node = reopen(&config, node);
    assert_eq!(files_in(&crate::wal::gen_dir(&logs, 0)), older);
    let log = log_of(&node);
    assert_eq!((log.generation, log.preexisting_documents), (2, 7));
    assert_eq!(log.first_log_id, "");
    assert_eq!(claims(&node, &first.log_id), None);
    assert_eq!(claims(&node, &second.log_id), None);
    assert_eq!(served_texts(&node).len(), 7);
    let resolved = crate::reshard::resolve_gen(&logs).unwrap();
    assert_eq!(resolved, crate::wal::gen_dir(&logs, 2));
    drop(node);
    remove_shard(&config);
}

/// An older version lost the newer log and went on in another: in the one before it, or in a
/// new one that has the first number, once somebody had moved the others away. The start says
/// so and changes nothing, and goes on in the live log once the lost one is out of the way.
#[test]
fn a_live_log_beside_a_newer_lost_one_is_not_passed_over() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _inside = runtime.enter();
    for begins_anew in [false, true] {
        let (config, node) = wal_shard("loss-live-log");
        flush_rows(&node, "row", 6);
        compacts_to_what_it_serves(&node);
        assert_eq!(log_of(&node).generation, 1);
        let lost = give_up(&config, &node);
        drop(node);
        let logs = logs_of(&config);
        let aside = logs.with_extension("aside");
        std::fs::create_dir(&aside).unwrap();
        let hidden = aside.join(lost.file_name().unwrap());
        std::fs::rename(&lost, &hidden).unwrap();
        let live = crate::wal::gen_dir(&logs, 0);
        if begins_anew {
            std::fs::rename(&live, aside.join("gen-000000")).unwrap();
        }
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        delete(&node, &[1, 2]).unwrap();
        append_text(&node, "kept").unwrap();
        runtime.block_on(node.flush_before_exit()).kept.unwrap();
        drop(node);

        std::fs::rename(&hidden, &lost).unwrap();
        let before = files_in(&live);
        let refusal = NodeServiceImpl::open(config.clone(), None).map(drop);
        let refusal = refusal.unwrap_err().to_string();
        assert!(refusal.contains("gen-000000 is a log"), "{refusal}");
        assert!(refusal.contains("gen-000001.broken"), "{refusal}");
        assert_eq!(files_in(&live), before);

        std::fs::rename(&lost, &hidden).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        runtime.block_on(node.rows_restored()).unwrap();
        assert_eq!(log_of(&node).generation, 0);
        assert_eq!(served_texts(&node).len(), 5, "begins anew: {begins_anew}");
        drop(node);
        std::fs::remove_dir_all(&aside).unwrap();
        remove_shard(&config);
    }
}

/// A manifest or a record that can't be read claims nothing from there on, and the shard
/// opens all the same.
#[test]
fn a_damaged_log_claims_what_can_be_read() {
    for damage in ["manifest", "record", "torn"] {
        let (config, node) = wal_shard("loss-damaged");
        flush_rows(&node, "row", 6);
        let (before, end) = (log_of(&node), high_watermark(&node));
        let lost = give_up(&config, &node);
        match damage {
            "manifest" => std::fs::write(lost.join("manifest.toml"), "no manifest").unwrap(),
            _ => {
                let row = |path: &PathBuf| path.to_string_lossy().contains("bucket-");
                let file = files_in(&lost).into_iter().find(|(path, _)| row(path));
                let (path, mut bytes) = file.unwrap();
                match damage {
                    "record" => *bytes.last_mut().unwrap() ^= 1,
                    _ => drop(bytes.pop()),
                }
                std::fs::write(path, bytes).unwrap();
            }
        }
        let node = reopen(&config, node);
        assert_eq!(served_texts(&node).len(), 6);
        let claimed = claims(&node, &before.log_id);
        assert!(claimed.is_none_or(|it| it < end), "{damage}: {claimed:?}");
        assert_eq!(log_of(&node).first_log_id, "", "{damage}");
        append_text(&node, "after").unwrap();
        drop(node);
        remove_shard(&config);
    }
}

/// The next log can be lost as well. It began over rows, so the third one claims nothing,
/// and the shard serves all it has.
#[test]
fn a_second_loss_claims_nothing() {
    let (config, node) = wal_shard("loss-twice");
    flush_rows(&node, "row", 3);
    give_up(&config, &node);
    let node = reopen(&config, node);
    let second = log_of(&node);
    append_rows(&node, "later", 1);
    node.flush_index().unwrap();
    give_up(&config, &node);
    let node = reopen(&config, node);
    assert_eq!(log_of(&node).generation, 2);
    assert_eq!(log_of(&node).passed_through(), Vec::<EarlierLog>::new());
    assert_ne!(log_of(&node).log_id, second.log_id);
    assert_eq!(served_texts(&node).len(), 4);
    drop(node);
    remove_shard(&config);
}

/// A log directory that can't be looked at is not an empty one.
#[test]
fn a_log_that_cannot_be_looked_at_is_an_error() {
    let (config, node) = wal_shard("loss-loop");
    flush_rows(&node, "row", 1);
    drop(node);
    let logs = logs_of(&config);
    std::fs::rename(&logs, logs.with_extension("aside")).unwrap();
    std::os::unix::fs::symlink(&logs, &logs).unwrap();
    crate::wal::latest_gen(&logs).unwrap_err();
    newest_gen(&logs).unwrap_err();
    assert!(NodeServiceImpl::open(config.clone(), None).is_err());
    remove_shard(&config);
}

/// A shard whose log is lost while it runs keeps every row, takes writes again without a
/// restart, and has all of the lost log.
#[test]
fn a_running_shard_goes_on_in_the_next_log() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _inside = runtime.enter();
    let (config, node) = wal_shard("loss-running");
    flush_rows(&node, "row", 3);
    append_rows(&node, "unsealed", 2);
    delete(&node, &[0, 3]).unwrap();
    let before = log_of(&node);
    let served = served_texts(&node);
    loses_records(&config, &node);
    let end = high_watermark(&node);
    look_after(&node.sealer);
    let log = log_of(&node);
    assert_eq!((log.generation, log.preexisting_documents), (1, 5));
    assert_eq!(log.first_log_id, before.first_log_id);
    assert_eq!(claims(&node, &before.log_id), Some(end));
    assert_eq!(served_texts(&node), served);
    append_text(&node, "after").unwrap();
    replayable_log(&config, &node);
    node.flush_index().unwrap();
    let node = reopen(&config, node);
    assert_eq!(served_texts(&node).len(), served.len() + 1);
    assert_eq!(claims(&node, &before.log_id), Some(end));
    drop(node);
    remove_shard(&config);
}

/// A stop at any step of the change leaves one log that describes the shard.
#[test]
fn a_stop_while_the_logs_change_leaves_a_shard_that_opens() {
    for seals in 0..3 {
        let (config, node) = wal_shard("loss-stopped");
        flush_rows(&node, "row", 3);
        append_rows(&node, "frozen", 2);
        // This seal ends after it has frozen its rows.
        faults::fail(shard_dir(&config), Step::Sync, 0, 1);
        node.seal_tail().unwrap_err();
        faults::clear(shard_dir(&config));
        look_after(&node.sealer);
        append_rows(&node, "unsealed", 1);
        delete(&node, &[1, 5]).unwrap();
        let before = log_of(&node);
        loses_records(&config, &node);
        let end = high_watermark(&node);
        assert!(node.sealer.begin_next_log().unwrap());
        for _ in 0..seals {
            assert!(node.seal_tail().unwrap());
        }
        let node = reopen(&config, node);
        let rows = [3, 5, 6][seals];
        assert_eq!(physical_rows(&read_shard(&node.state)), rows);
        if seals == 2 {
            assert_eq!(claims(&node, &before.log_id), Some(end));
            assert_eq!(served_texts(&node).len(), 4);
        } else {
            assert!(claims(&node, &before.log_id).is_none_or(|it| it < end));
        }
        append_text(&node, "after").unwrap();
        node.flush_index().unwrap();
        let node = reopen(&config, node);
        assert_eq!(physical_rows(&read_shard(&node.state)), rows + 1);
        assert!(!logs_of(&config).join("next").exists());
        drop(node);
        remove_shard(&config);
    }
}

/// A next log that another time has left is never taken, though the numbers of its rows and
/// of its generation fit, and nothing of it stays for a later open.
#[test]
fn a_next_log_of_another_time_is_not_taken() {
    let (from, node) = wal_shard("loss-old-next");
    flush_rows(&node, "old", 4);
    delete(&node, &[1]).unwrap();
    loses_records(&from, &node);
    assert!(node.sealer.begin_next_log().unwrap());
    for is_lost in [false, true] {
        let (config, own) = wal_shard("loss-own-next");
        flush_rows(&own, "own", 4);
        let before = log_of(&own);
        if is_lost {
            give_up(&config, &own);
        }
        let left = logs_of(&config).join("next");
        copy_folder(&logs_of(&from).join("next"), &left);
        let own = reopen(&config, own);
        assert!(!left.exists(), "lost: {is_lost}");
        assert_eq!(served_texts(&own).len(), 4, "lost: {is_lost}");
        assert_eq!(log_of(&own).first_log_id, before.first_log_id);
        drop(own);
        remove_shard(&config);
    }
    drop(node);
    remove_shard(&from);
}

fn copy_folder(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let (from, name) = entry.map(|it| (it.path(), it.file_name())).unwrap();
        if from.is_dir() {
            copy_folder(&from, &to.join(name));
        } else {
            std::fs::copy(from, to.join(name)).unwrap();
        }
    }
}

/// A document that waits for its vector can't be sealed, so the log stays lost and the
/// shard says so.
#[test]
fn a_row_that_is_open_keeps_the_lost_log() {
    let (config, node) = wal_shard("loss-open-row");
    flush_rows(&node, "row", 2);
    append_text(&node, "waits").unwrap();
    loses_records(&config, &node);
    look_after(&node.sealer);
    assert_eq!(log_of(&node).generation, 0);
    node.apply_batch(vectors(9, 1), None).unwrap_err();
    assert_eq!(served_texts(&node).len(), 3, "searches go on");
    drop(node);
    remove_shard(&config);
}

/// The disk keeps garbage where the bytes were that it could not write: with a wrong bit, or
/// zeros. A start goes on from the last flush all the same, also if the shard could not begin
/// the next log or has not come to it.
#[test]
fn garbage_behind_the_last_flush_does_not_keep_a_shard_from_starting() {
    for (zeros, waits, looks) in [
        (false, true, true),
        (true, true, true),
        (false, false, false),
        (true, false, false),
    ] {
        let label = format!("zeros: {zeros}, waits: {waits}");
        let (config, node) = wal_shard("loss-garbage");
        flush_rows(&node, "row", 3);
        let generation = crate::wal::gen_dir(&logs_of(&config), 0);
        let flushed = files_in(&generation);
        append_rows(&node, "later", 1);
        if waits {
            append_text(&node, "waits").unwrap();
        }
        assert!(faults::fail_every_file(&generation) > 0);
        node.flush_index().unwrap_err();
        let mut damaged = 0;
        for (path, mut bytes) in files_in(&generation) {
            let safe = flushed.get(&path).map_or(0, Vec::len);
            if path.extension().is_none_or(|it| it != "wal") || bytes.len() == safe {
                continue;
            }
            match zeros {
                true => bytes[safe..].fill(0),
                false => *bytes.last_mut().unwrap() ^= 1,
            }
            std::fs::write(&path, bytes).unwrap();
            damaged += 1;
        }
        assert!(damaged > 0, "{label}");
        if looks {
            look_after(&node.sealer);
        }
        let node = reopen(&config, node);
        assert_eq!(log_of(&node).generation, 0, "{label}");
        assert_eq!(served_texts(&node).len(), 3, "{label}");
        append_rows(&node, "again", 2);
        node.flush_index().unwrap();
        replayable_log(&config, &node);
        let node = reopen(&config, node);
        assert_eq!(served_texts(&node).len(), 5, "{label}");
        drop(node);
        remove_shard(&config);
    }
}

/// The bindings of a shard without rows are in its log alone.
#[test]
fn an_empty_shard_keeps_its_name_after_a_loss() {
    let (config, node) = wal_shard("loss-empty");
    let before = log_of(&node);
    give_up(&config, &node);
    let node = reopen(&config, node);
    assert_eq!(log_of(&node).first_log_id, before.first_log_id);
    append_rows(&node, "row", 1);
    let records = replayable_log(&config, &node);
    assert!(matches!(records[0], Op::AddDocuments(_)));
    drop(node);
    remove_shard(&config);
}
