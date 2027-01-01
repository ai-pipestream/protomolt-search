//! Starts that find a damaged log, or two that can be the shard's.

use super::*;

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
        // The older version doesn't know this file.
        let note = logs.join("newest-log.toml");
        let noted = std::fs::read(&note).unwrap();
        std::fs::remove_file(&note).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        delete(&node, &[1, 2]).unwrap();
        append_text(&node, "kept").unwrap();
        runtime.block_on(node.flush_before_exit()).kept.unwrap();
        drop(node);

        std::fs::write(&note, noted).unwrap();
        std::fs::rename(&hidden, &lost).unwrap();
        let before = files_in(&live);
        let refusal = NodeServiceImpl::open(config.clone(), None).map(drop);
        let refusal = refusal.unwrap_err().to_string();
        assert!(refusal.contains("gen-000000 is a log"), "{refusal}");
        assert!(refusal.contains("gen-000001.broken"), "{refusal}");
        assert!(refusal.contains("remove newest-log.toml"), "{refusal}");
        assert_eq!(files_in(&live), before);

        std::fs::rename(&lost, &hidden).unwrap();
        let refusal = NodeServiceImpl::open(config.clone(), None).map(drop);
        assert!(refusal.unwrap_err().contains("newest-log.toml"));
        std::fs::remove_file(&note).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        runtime.block_on(node.rows_restored()).unwrap();
        assert_eq!(log_of(&node).generation, 0);
        assert_eq!(served_texts(&node).len(), 5, "begins anew: {begins_anew}");
        drop(node);
        std::fs::remove_dir_all(&aside).unwrap();
        remove_shard(&config);
    }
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

/// A flush that confirmed only a delete, and its marker is damaged. The marker before it is
/// for as many rows: a start from there would take the delete out of the log, and the next
/// compaction would bring the row back.
#[test]
fn a_start_does_not_lose_a_delete_with_the_marker_of_its_flush() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _inside = runtime.enter();
    // After a compaction the rows are older than their log.
    for (compacts, zeros) in [(false, false), (false, true), (true, false), (true, true)] {
        let label = format!("compacts: {compacts}, zeros: {zeros}");
        let (config, node) = wal_shard("loss-confirmed-delete");
        flush_rows(&node, "row", 6);
        if compacts {
            compacts_to_what_it_serves(&node);
        }
        delete(&node, &[1]).unwrap();
        node.flush_index().unwrap();
        let generation = newest_gen(&logs_of(&config)).unwrap().unwrap().dir;
        let markers = crate::wal::markers_path(&generation);
        let safe = std::fs::metadata(&markers).unwrap().len() as usize;
        delete(&node, &[2]).unwrap();
        node.flush_index().unwrap();
        drop(node);
        let whole = std::fs::read(&markers).unwrap();
        let mut damaged = whole.clone();
        match zeros {
            true => damaged[safe..].fill(0),
            false => *damaged.last_mut().unwrap() ^= 1,
        }
        std::fs::write(&markers, damaged).unwrap();
        let before = files_in(&generation);
        let refusal = NodeServiceImpl::open(config.clone(), None).map(drop);
        let refusal = refusal.expect_err(&label).to_string();
        assert!(refusal.contains("row 2 is deleted"), "{label}: {refusal}");
        assert_eq!(files_in(&generation), before, "{label}");

        // As the refusal says: with the file back, or in a log over what the files have.
        std::fs::write(&markers, whole).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 4, "{label}");
        drop(node);
        std::fs::rename(&generation, generation.with_extension("broken")).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 4, "{label}");
        assert_eq!(log_of(&node).generation, 1 + u64::from(compacts), "{label}");
        drop(node);
        remove_shard(&config);
    }
}
