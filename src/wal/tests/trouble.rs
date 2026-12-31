//! Files that can't be trusted, and records that a reader must not see yet.

use super::*;
use crate::pb::LogState;
use crate::wal::faults::{self, Step};

fn state(log: &WalWriter) -> Option<LogState> {
    log.cannot_log()
        .map(|it| crate::pb::LogTrouble::from(it).state())
}

/// If the folder's own sync fails, the names of new files can be gone, so every file is
/// written anew.
#[test]
fn a_folder_that_fails_its_sync_distrusts_every_file() {
    let dir = tempdir("folder-sync");
    let mut log = WalWriter::create(&dir, manifest(4)).unwrap();
    for id in 0..12 {
        log.append(doc_op(id)).unwrap();
    }
    let files = generation_files(log.dir()).unwrap();
    // The folder comes after its files.
    faults::fail(log.dir(), Step::Sync, files.len(), 1);
    log.flush().unwrap_err();
    assert!(!faults::clear(log.dir()));
    log.flush().unwrap_err();
    assert!(log.stage([doc_op(12)]).is_err());
    let number = |path: &PathBuf| {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(path).unwrap().ino()
    };
    // Open, so that no new file gets the number of an old one.
    let old: Vec<_> = files.iter().map(|it| File::open(it).unwrap()).collect();
    let before: Vec<_> = files.iter().map(number).collect();
    let anew = log.begin_anew().unwrap().unwrap().write().unwrap();
    log.go_on(Some(anew)).unwrap();
    for (path, before) in files.iter().zip(before) {
        assert_ne!(number(path), before, "{}", path.display());
    }
    drop(old);
    log.flush().unwrap();
    assert_eq!(read_clocked_records(log.dir(), 0).unwrap().len(), 12);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A last record that is cut short reads like one that is still being written. The writer
/// knows how many there are.
#[test]
fn a_file_that_lacks_its_last_record_is_lost() {
    let dir = tempdir("short-file");
    let mut log = WalWriter::create(&dir, manifest(1)).unwrap();
    for id in 0..3 {
        log.append(doc_op(id)).unwrap();
    }
    faults::fail(log.dir(), Step::Sync, 0, 1);
    log.flush().unwrap_err();
    let path = bucket_path(log.dir(), 0);
    let mut bytes = std::fs::read(&path).unwrap();
    let mut last = 0;
    loop {
        let length = u32::from_le_bytes(bytes[last..last + 4].try_into().unwrap());
        let next = last + 8 + length as usize;
        if next == bytes.len() {
            break;
        }
        last = next;
    }
    // As long as before, but the frame says that it goes on behind the end.
    bytes[last + 1] = 0xff;
    std::fs::write(&path, bytes).unwrap();
    let written = log.begin_anew().unwrap().unwrap().write();
    assert_eq!(written.err().unwrap().kind(), io::ErrorKind::InvalidData);
    assert_eq!(state(&log), Some(LogState::Lost));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A write that is in the file and not in the shard yet can be taken back. A reader that
/// has met it reads what comes in its place.
#[test]
fn a_reader_forgets_a_record_beyond_its_window() {
    let dir = tempdir("beyond-window");
    let mut log = WalWriter::create(&dir, manifest(1)).unwrap();
    log.append(doc_op(0)).unwrap();
    log.flush().unwrap();
    let mut tail = ClockedTail::start(log.dir(), 0);
    let staged = log.stage([doc_op(1)]).unwrap();
    assert_eq!(tail.read_through(1).unwrap().len(), 1);
    log.withdraw(staged);
    log.append(doc_op(2)).unwrap();
    log.flush().unwrap();
    let read = tail.read_through(2).unwrap();
    assert_eq!(read, read_clocked_records(log.dir(), 1).unwrap());
    assert_eq!(read[0].op, Some(doc_op(2)));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A write that is taken back has changed nothing, so the log still has the rows of the one
/// that it was made from.
#[test]
fn a_write_that_is_taken_back_leaves_the_origin() {
    let dir = tempdir("origin-stays");
    let mut old = WalWriter::create(&dir, manifest(1)).unwrap();
    old.append(doc_op(0)).unwrap();
    old.flush().unwrap();
    let mut next = manifest(1);
    next.generation = 1;
    next.log_id = "next-log".into();
    let mut log = WalWriter::create(&dir, next).unwrap();
    log.takes_over_from(old.origin_at(1), Vec::new()).unwrap();
    let staged = log.stage([doc_op(1)]).unwrap();
    log.withdraw(staged);
    let marker = wal_record::Op::Flush(FlushMarker { sealed_rows: 1 });
    log.append(marker).unwrap();
    let from = log.made_from().unwrap();
    assert_eq!(from.clock, log.high_watermark());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A cutover can bring another log while the files of the one before are written anew. They
/// don't become files of the new one.
#[test]
fn files_of_another_log_are_not_taken() {
    let dir = tempdir("other-log");
    let mut old = WalWriter::create(&dir, manifest(1)).unwrap();
    old.append(doc_op(0)).unwrap();
    faults::fail(old.dir(), Step::Sync, 0, 1);
    old.flush().unwrap_err();
    let written = old.begin_anew().unwrap().unwrap().write().unwrap();
    // Alike but for its name.
    let other = dir.join("other");
    let mut named = manifest(1);
    named.log_id = "other-log".into();
    let mut log = WalWriter::create(&other, named).unwrap();
    log.append(doc_op(0)).unwrap();
    log.go_on(Some(written)).unwrap();
    log.append(doc_op(1)).unwrap();
    log.flush().unwrap();
    assert_eq!(read_clocked_records(log.dir(), 0).unwrap().len(), 2);
    std::fs::remove_dir_all(&dir).unwrap();
}
