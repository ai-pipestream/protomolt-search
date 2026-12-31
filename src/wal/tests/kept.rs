//! What an orderly stop keeps of the log for the next start.

use super::recover::{bytes_of, clocks, delete_op, marker};
use super::*;

/// The id of the first row in `manifest`.
const FIRST: u64 = 25_000_000;

/// The log of a shard that seals two rows. Behind them are a whole row, the
/// delete of the first one, and a row that waits for its vector.
fn a_log_with_an_open_row(tag: &str) -> (PathBuf, WalWriter) {
    let dir = tempdir(tag);
    let mut writer = WalWriter::create(&dir, manifest(4)).unwrap();
    for id in [FIRST, FIRST + 1] {
        writer.append(doc_op(id)).unwrap();
        writer.append(add_op(id)).unwrap();
    }
    writer.append(marker(2)).unwrap();
    writer.append(doc_op(FIRST + 2)).unwrap();
    writer.append(add_op(FIRST + 2)).unwrap();
    writer.append(delete_op(FIRST)).unwrap();
    writer.append(doc_op(FIRST + 3)).unwrap();
    (dir, writer)
}

fn stopped(tag: &str) -> (PathBuf, PathBuf) {
    let (dir, mut writer) = a_log_with_an_open_row(tag);
    assert_eq!(writer.high_watermark(), 9);
    writer.keep_for_the_next_start(4).unwrap();
    let generation = writer.dir().to_path_buf();
    let on_disk: Vec<u64> = (1..=9).collect();
    assert_eq!(clocks(&generation), on_disk, "ahead of the note");
    (dir, generation)
}

fn open(dir: &Path, sealed_rows: u64) -> io::Result<WalWriter> {
    open_or_create(dir, sealed_rows, manifest(4))
}

/// The clocks of the records that the node applies again.
fn kept_clocks(writer: &WalWriter) -> Vec<u64> {
    let mut records = writer.kept_rows().unwrap().records().unwrap();
    std::iter::from_fn(|| records.next().unwrap())
        .map(|record| record.clock)
        .collect()
}

#[test]
fn the_next_open_has_every_record_of_the_stop() {
    let (dir, generation) = stopped("kept");
    // An open whose process crashes before the rows are back changes nothing.
    for _ in 0..2 {
        let writer = open(&dir, 2).unwrap();
        assert_eq!(kept_clocks(&writer), [6, 7, 8, 9]);
        let kept = writer.kept_rows().unwrap();
        assert_eq!((kept.slots(), kept.rows()), ((3, 4), 2));
        assert_eq!(kept.deleted(), [FIRST]);
        assert_eq!(writer.high_watermark(), 9);
        assert_eq!(writer.durable_clock(), 5);
    }

    // A crash later loses what came after the start, and nothing else.
    let mut writer = open(&dir, 2).unwrap();
    assert!(writer.rows_are_back());
    assert!(writer.kept_rows().is_none());
    writer.append(add_op(FIRST + 3)).unwrap();
    writer.flush().unwrap();
    drop(writer);
    let mut writer = open(&dir, 2).unwrap();
    assert_eq!(kept_clocks(&writer), [6, 7, 8, 9]);

    // Once the rows are sealed, the note says nothing any more.
    assert!(writer.rows_are_back());
    writer.append(add_op(FIRST + 3)).unwrap();
    writer.append(marker(4)).unwrap();
    writer.flush().unwrap();
    drop(writer);
    assert!(open(&dir, 4).unwrap().kept_rows().is_none());
    assert_eq!(clocks(&generation), (1..=11).collect::<Vec<_>>());
    assert!(!note_path(&generation).exists());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Without a note the end of the process was a crash.
#[test]
fn a_log_without_a_note_is_cut() {
    let (dir, mut writer) = a_log_with_an_open_row("kept-crash");
    writer.flush().unwrap();
    let generation = writer.dir().to_path_buf();
    drop(writer);
    assert!(open(&dir, 2).unwrap().kept_rows().is_none());
    assert_eq!(clocks(&generation), [1, 2, 3, 4, 5]);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A build that does not know the note cuts the rows and goes on at their
/// clocks.
#[test]
fn a_note_about_other_records_is_dropped() {
    let (dir, generation) = stopped("kept-stale");
    let note = std::fs::read(note_path(&generation)).unwrap();
    std::fs::remove_file(note_path(&generation)).unwrap();
    let mut writer = open(&dir, 2).unwrap();
    for id in FIRST + 2..FIRST + 6 {
        writer.append(doc_op(id)).unwrap();
    }
    assert_eq!(writer.high_watermark(), 9);
    writer.flush().unwrap();
    drop(writer);
    std::fs::write(note_path(&generation), note).unwrap();

    let writer = open(&dir, 2).unwrap();
    assert!(writer.kept_rows().is_none());
    assert_eq!(writer.high_watermark(), 5);
    assert_eq!(clocks(&generation), [1, 2, 3, 4, 5]);
    assert!(!note_path(&generation).exists());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Take the first row behind the flush out of its file.
fn lose_the_open_row(generation: &Path) {
    let bucket = bucket_path(generation, bucket_of(FIRST + 2, 4) as u32);
    let mut reader = RecordReader::open(&bucket).unwrap();
    let mut keep = 0;
    while let Some(record) = reader.next_record().unwrap() {
        if record.clock >= 6 {
            break;
        }
        keep = reader.offset();
    }
    let file = OpenOptions::new().write(true).open(&bucket).unwrap();
    file.set_len(keep).unwrap();
}

/// The records behind one that is missing describe rows that are not all
/// there, so none of them comes back.
#[test]
fn a_note_about_a_log_with_a_gap_is_dropped() {
    let (dir, generation) = stopped("kept-gap");
    lose_the_open_row(&generation);
    assert!(open(&dir, 2).unwrap().kept_rows().is_none());
    assert_eq!(clocks(&generation), [1, 2, 3, 4, 5]);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The node must not take the rows for complete.
#[test]
fn a_record_that_goes_after_the_open_is_missed() {
    let (dir, generation) = stopped("kept-gone");
    let writer = open(&dir, 2).unwrap();
    lose_the_open_row(&generation);
    let mut records = writer.kept_rows().unwrap().records().unwrap();
    let error = records.next().unwrap_err().to_string();
    assert!(error.contains("clock 5, before 9"), "{error}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Rows are at stake, so nobody but the operator gives them up.
#[test]
fn a_note_that_cannot_be_read_stops_the_open() {
    let (dir, generation) = stopped("kept-unreadable");
    let note = note_path(&generation);
    std::fs::write(&note, "clock = 9\n").unwrap();
    let before = bytes_of(&generation);
    let refusal = open(&dir, 2).err().unwrap().to_string();
    assert!(refusal.contains(&note.display().to_string()), "{refusal}");
    assert!(refusal.contains("remove it to go on"), "{refusal}");
    assert_eq!(bytes_of(&generation), before);

    std::fs::remove_file(&note).unwrap();
    assert!(open(&dir, 2).unwrap().kept_rows().is_none());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A stop that comes while the rows are on their way back. The note is there
/// already, so a disk that takes no other one costs no row.
#[test]
fn a_stop_keeps_rows_that_are_not_back_yet() {
    let (dir, generation) = stopped("kept-again");
    let before = bytes_of(&generation);
    let mut writer = open(&dir, 2).unwrap();
    let blocked = note_path(&generation).with_extension("toml.room");
    std::fs::remove_file(&blocked).unwrap();
    std::fs::create_dir(&blocked).unwrap();
    assert!(writer.leave_rows_for_the_next_start());
    writer.keep_for_the_next_start(4).unwrap();
    assert_eq!(writer.noted_rows(), 4);
    std::fs::remove_dir(&blocked).unwrap();
    assert!(!writer.rows_are_back(), "the process ends");
    drop(writer);
    assert_eq!(bytes_of(&generation), before);
    assert_eq!(kept_clocks(&open(&dir, 2).unwrap()), [6, 7, 8, 9]);

    let (dir_whole, mut writer) = a_log_with_an_open_row("kept-none");
    assert!(!writer.leave_rows_for_the_next_start(), "there are none");
    assert!(writer.rows_are_back());
    drop(writer);
    std::fs::remove_dir_all(&dir_whole).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}
