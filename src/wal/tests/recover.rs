//! The cut a reopening generation takes back to its last durable point.

use super::*;
use crate::pb::wal::{LoggedDeleteDocument, LoggedReplacement};

fn marker(sealed_rows: u64) -> wal_record::Op {
    wal_record::Op::Flush(FlushMarker { sealed_rows })
}

fn delete_op(doc_id: u64) -> wal_record::Op {
    wal_record::Op::DeleteDocument(LoggedDeleteDocument { doc_id })
}

fn replace_op(old_doc_id: u64, new_doc_id: u64) -> wal_record::Op {
    wal_record::Op::Replacement(LoggedReplacement {
        old_doc_id,
        new_doc_id,
    })
}

/// A synced generation holding `ops` at clocks `1..=ops.len()`.
fn generation_of(tag: &str, manifest: WalManifest, ops: Vec<wal_record::Op>) -> (PathBuf, PathBuf) {
    let dir = tempdir(tag);
    let mut writer = WalWriter::create(&dir, manifest).unwrap();
    for op in ops {
        writer.append(op).unwrap();
    }
    writer.flush().unwrap();
    drop(writer);
    let generation = gen_dir(&dir, 0);
    (dir, generation)
}

fn cut(generation: &Path, sealed_rows: u64) -> io::Result<Recovery> {
    cut_to_durable_point(generation, &read_manifest(generation).unwrap(), sealed_rows)
}

fn clocks(generation: &Path) -> Vec<u64> {
    read_clocked_records(generation, 0)
        .unwrap()
        .iter()
        .map(|record| record.clock)
        .collect()
}

/// Every byte of every file of the generation.
fn bytes_of(generation: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files: Vec<_> = std::fs::read_dir(generation)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .map(|path| (path.clone(), std::fs::read(path).unwrap()))
        .collect();
    files.sort();
    files
}

/// Rows 0..4 sealed, a delete and a replacement of sealed rows, rows 4..6
/// sealed, then a delete, a row and a marker that never became durable.
fn two_seals_and_a_tail() -> Vec<wal_record::Op> {
    let mut ops: Vec<_> = (0..4).map(add_op).collect();
    ops.push(marker(4));
    ops.push(delete_op(1));
    ops.push(replace_op(2, 4));
    ops.extend((4..6).map(add_op));
    ops.push(marker(6));
    ops.push(delete_op(3));
    ops.push(add_op(6));
    ops.push(marker(7));
    ops
}

#[test]
fn the_cut_keeps_every_file_through_the_marker_for_the_sealed_rows() {
    let (dir, generation) = generation_of("cut_marker", manifest(4), two_seals_and_a_tail());
    let recovery = cut(&generation, 6).unwrap();
    assert_eq!(
        recovery,
        Recovery {
            fence_clock: 10,
            dropped: 3,
            tombstones: vec![1, 2],
        }
    );
    assert_eq!(clocks(&generation), (1..=10).collect::<Vec<_>>());
    assert_eq!(read_all(&markers_path(&generation)).unwrap().len(), 2);

    let mut writer = WalWriter::resume(&generation, read_manifest(&generation).unwrap()).unwrap();
    assert_eq!(writer.high_watermark(), 10);
    writer.append(delete_op(0)).unwrap();
    writer.append(add_op(6)).unwrap();
    writer.flush().unwrap();
    drop(writer);
    assert_eq!(clocks(&generation), (1..=12).collect::<Vec<_>>());
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn the_cut_is_at_the_last_marker_for_the_sealed_rows() {
    let mut ops: Vec<_> = (0..4).map(add_op).collect();
    ops.push(marker(4));
    ops.push(delete_op(1));
    ops.push(marker(4));
    ops.push(delete_op(2));
    let (dir, generation) = generation_of("cut_last_marker", manifest(4), ops);
    let recovery = cut(&generation, 4).unwrap();
    assert_eq!(
        recovery,
        Recovery {
            fence_clock: 7,
            dropped: 1,
            tombstones: vec![1],
        }
    );
    assert_eq!(clocks(&generation), (1..=7).collect::<Vec<_>>());
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_cut_log_is_cut_no_further_by_a_second_open() {
    let (dir, generation) = generation_of("cut_twice", manifest(4), two_seals_and_a_tail());
    cut(&generation, 6).unwrap();
    let kept = bytes_of(&generation);
    let again = cut(&generation, 6).unwrap();
    assert_eq!(
        again,
        Recovery {
            fence_clock: 10,
            dropped: 0,
            tombstones: vec![1, 2],
        }
    );
    assert_eq!(bytes_of(&generation), kept);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_marker_past_a_missing_record_is_no_durable_point() {
    let (dir, generation) = generation_of("cut_gap", manifest(4), two_seals_and_a_tail());
    // Row 5's record (clock 9) is lost from its bucket: the marker for six
    // rows at clock 10 follows a record that is not on disk.
    let bucket = bucket_path(&generation, bucket_of(5, 4) as u32);
    let records = read_all(&bucket).unwrap();
    let lost = records
        .iter()
        .position(|record| record.clock == 9)
        .expect("row 5 is logged at clock 9");
    let mut reader = RecordReader::open(&bucket).unwrap();
    for _ in 0..lost {
        reader.next_record().unwrap();
    }
    let kept = reader.offset();
    drop(reader);
    OpenOptions::new()
        .write(true)
        .open(&bucket)
        .unwrap()
        .set_len(kept)
        .unwrap();
    let before = bytes_of(&generation);

    let refusal = cut(&generation, 6).unwrap_err();
    assert_eq!(refusal.kind(), io::ErrorKind::InvalidData);
    assert!(
        refusal.to_string().contains("seals 6 rows") && refusal.to_string().contains("no flush"),
        "the refusal names the rows it found no marker for: {refusal}"
    );
    assert_eq!(bytes_of(&generation), before, "a refused open cuts nothing");

    // The same log still describes a catalog sealing four rows.
    let recovery = cut(&generation, 4).unwrap();
    assert_eq!(recovery.fence_clock, 5);
    assert_eq!(recovery.tombstones, Vec::<u64>::new());
    assert_eq!(clocks(&generation), (1..=5).collect::<Vec<_>>());
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_log_with_no_marker_is_cut_whole_over_the_rows_it_started_over() {
    let mut started_over_nine = manifest(4);
    started_over_nine.preexisting_vectors = 9;
    started_over_nine.preexisting_documents = 7;
    let ops = vec![add_op(9), delete_op(2), add_op(10)];
    let (dir, generation) = generation_of("cut_whole", started_over_nine, ops);
    let recovery = cut(&generation, 9).unwrap();
    assert_eq!(
        recovery,
        Recovery {
            fence_clock: 0,
            dropped: 3,
            tombstones: Vec::new(),
        }
    );
    assert_eq!(clocks(&generation), Vec::<u64>::new());
    let mut writer = WalWriter::resume(&generation, read_manifest(&generation).unwrap()).unwrap();
    writer.append(add_op(9)).unwrap();
    writer.flush().unwrap();
    drop(writer);
    assert_eq!(clocks(&generation), vec![1]);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_log_with_no_marker_for_the_sealed_rows_is_refused_uncut() {
    for (tag, sealed_rows) in [("cut_refused_short", 5u64), ("cut_refused_long", 8)] {
        let (dir, generation) = generation_of(tag, manifest(4), two_seals_and_a_tail());
        let before = bytes_of(&generation);
        let refusal = cut(&generation, sealed_rows).unwrap_err();
        assert_eq!(refusal.kind(), io::ErrorKind::InvalidData);
        assert!(
            refusal
                .to_string()
                .contains(&format!("seals {sealed_rows} rows")),
            "the refusal names the catalog's rows: {refusal}"
        );
        assert_eq!(bytes_of(&generation), before, "a refused open cuts nothing");
        std::fs::remove_dir_all(&dir).ok();
    }
}

#[cfg(unix)]
#[test]
fn the_cut_fails_on_a_marker_file_it_cannot_examine() {
    let (dir, generation) = generation_of("cut_loop", manifest(4), vec![add_op(0), add_op(1)]);
    let markers = markers_path(&generation);
    std::fs::remove_file(&markers).ok();
    std::os::unix::fs::symlink(&markers, &markers).unwrap();
    let error = cut(&generation, 0).unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc::ELOOP), "{error}");
    let rows = read_all(&bucket_path(&generation, bucket_of(0, 4) as u32)).unwrap();
    assert_eq!(rows.len(), 2, "nothing is cut");
    std::fs::remove_dir_all(&dir).ok();
}
