//! Bytes of a log that are not what was written, before and behind what was confirmed.

use super::recover::{bytes_of, clocks, cut, delete_op, generation_of, marker};
use super::sources::source_op;
use super::*;
use crate::wal::faults;
use std::os::unix::fs::MetadataExt;

#[derive(Clone, Copy, Debug)]
enum Garbage {
    WrongBit,
    Zeros,
}

const GARBAGE: [Garbage; 2] = [Garbage::WrongBit, Garbage::Zeros];

/// Put `garbage` where the bytes of `path` in `range` were.
fn damage(path: &Path, range: std::ops::Range<usize>, garbage: Garbage) {
    let mut bytes = std::fs::read(path).unwrap();
    match garbage {
        Garbage::WrongBit => bytes[range.end - 1] ^= 1,
        Garbage::Zeros => bytes[range].fill(0),
    }
    std::fs::write(path, bytes).unwrap();
}

/// A generation of `ops`, and how long each file with records behind the first `sealed` of
/// them was before those.
fn with_a_tail(
    tag: &str,
    ops: &[wal_record::Op],
    sealed: usize,
) -> (PathBuf, PathBuf, Vec<(PathBuf, usize)>) {
    let dir = tempdir(tag);
    let mut writer = WalWriter::create(&dir, manifest(4)).unwrap();
    for op in &ops[..sealed] {
        writer.append(op.clone()).unwrap();
    }
    writer.flush().unwrap();
    let generation = writer.dir().to_path_buf();
    let before = bytes_of(&generation);
    for op in &ops[sealed..] {
        writer.append(op.clone()).unwrap();
    }
    writer.flush().unwrap();
    drop(writer);
    let mut tails = Vec::new();
    for (path, bytes) in bytes_of(&generation) {
        let length = before.iter().find(|(it, _)| *it == path);
        let length = length.map_or(0, |(_, bytes)| bytes.len());
        if path.extension().is_some_and(|it| it == "wal") && bytes.len() > length {
            tails.push((path, length));
        }
    }
    (dir, generation, tails)
}

fn source(id: u64) -> crate::pb::ProtobufSource {
    crate::pb::ProtobufSource {
        descriptor_set: b"descriptor".to_vec(),
        message_type: "example.Record".into(),
        payload: id.to_le_bytes().to_vec(),
    }
}

/// Four rows and their marker, then a delete, three rows and a marker for them.
fn rows_and_a_tail() -> Vec<wal_record::Op> {
    let mut ops: Vec<_> = (0..4).map(|id| source_op(id, &source(id))).collect();
    ops.push(marker(4));
    ops.push(delete_op(1));
    ops.extend((4..7).map(|id| source_op(id, &source(id))));
    ops.push(marker(7));
    ops
}

/// Garbage behind the last durable point ends the file there, in any of them or in all, and
/// the log goes on behind the point, with documents that have a source too. The delete behind
/// the point has a marker of its own, which a flush can have confirmed: if that is there and
/// the delete is not, the open is refused.
#[test]
fn garbage_behind_the_durable_point_is_cut_and_said() {
    garbage_behind_the_durable_point_is_cut(true);
}

/// The files can't be synced after the cut, so each that is cut is written anew.
#[test]
fn garbage_is_cut_from_files_that_cannot_be_synced() {
    garbage_behind_the_durable_point_is_cut(false);
}

fn garbage_behind_the_durable_point_is_cut(can_sync: bool) {
    let ops = rows_and_a_tail();
    let (dir, _, tails) = with_a_tail("garbage_files", &ops, 5);
    std::fs::remove_dir_all(&dir).unwrap();
    let files = tails.len();
    assert!(files > 2, "rows, markers and sources: {tails:?}");
    let mut refusals = 0;
    for garbage in GARBAGE {
        // The last choice is all of them.
        for chosen in 0..=files {
            let label = format!("{garbage:?} in {chosen} of {files}");
            let (dir, generation, tails) = with_a_tail("garbage_behind", &ops, 5);
            for (at, (path, length)) in tails.iter().enumerate() {
                if chosen == at || chosen == files {
                    let end = std::fs::metadata(path).unwrap().len() as usize;
                    damage(path, *length..end, garbage);
                }
            }
            let has_the_delete = |path: &Path| {
                *path == bucket_path(&generation, crate::reshard::bucket_of(1, 4) as u32)
            };
            let numbers = || {
                tails
                    .iter()
                    .map(|(path, _)| number_of(path))
                    .collect::<Vec<_>>()
            };
            let before = numbers();
            if !can_sync {
                assert!(faults::fail_every_file(&generation) >= files);
            }
            // A wrong bit in all of them leaves that marker, which isn't the last.
            let is_gone = match tails.get(chosen) {
                Some((path, _)) => has_the_delete(path),
                None => matches!(garbage, Garbage::WrongBit),
            };
            if is_gone {
                refusals += 1;
                let refusal = cut(&generation, 4).unwrap_err().to_string();
                assert!(refusal.contains("nothing is cut"), "{label}: {refusal}");
                faults::clear(&generation);
                std::fs::remove_dir_all(&dir).unwrap();
                continue;
            }
            let recovery = cut(&generation, 4).unwrap();
            faults::clear(&generation);
            assert!(recovery.damage.is_some(), "{label}");
            for (at, (old, new)) in before.into_iter().zip(numbers()).enumerate() {
                let is_damaged = chosen == at || chosen == files;
                assert!(can_sync || !is_damaged || old != new, "{label}: {at}");
                assert!(!can_sync || old == new, "{label}: {at}");
            }
            let end = recovery.fence_clock;
            assert!((5..=7).contains(&end), "{label}: {end}");
            assert_eq!(clocks(&generation), (1..=end).collect::<Vec<_>>());
            assert_eq!(cut(&generation, 4).unwrap().damage, None, "{label}");

            let held = read_manifest(&generation).unwrap();
            let mut writer = WalWriter::resume(&generation, held).unwrap();
            for id in 4..6 {
                writer.append(source_op(id, &source(id + 100))).unwrap();
            }
            writer.append(marker(6)).unwrap();
            writer.flush().unwrap();
            drop(writer);
            let last = *clocks(&generation).last().unwrap();
            assert_eq!(cut(&generation, 6).unwrap().fence_clock, last, "{label}");
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }
    assert_eq!(refusals, 3);
}

fn number_of(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().ino()
}

/// A file of sources that no record of the log needs, and that isn't one, is emptied, also
/// if it can't be synced.
#[test]
fn a_file_of_sources_that_is_garbage_is_emptied() {
    let mut ops: Vec<_> = (0..4).map(add_op).collect();
    ops.push(marker(4));
    ops.push(source_op(4, &source(4)));
    for can_sync in [true, false] {
        let (dir, generation, _) = with_a_tail("garbage_sources", &ops, 5);
        let sources = generation.join("sources.wal");
        damage(&sources, 0..8, Garbage::Zeros);
        if !can_sync {
            faults::fail_every_file(&generation);
        }
        assert!(cut(&generation, 4).unwrap().damage.is_some());
        faults::clear(&generation);
        assert_eq!(std::fs::metadata(&sources).unwrap().len(), 0);
        let held = read_manifest(&generation).unwrap();
        let mut writer = WalWriter::resume(&generation, held).unwrap();
        writer.append(source_op(4, &source(5))).unwrap();
        writer.append(marker(5)).unwrap();
        writer.flush().unwrap();
        drop(writer);
        assert_eq!(cut(&generation, 5).unwrap().damage, None);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Garbage before a durable point refuses the open, in any file, and nothing is cut: also
/// where an earlier marker names the same rows, which would bring a deleted row back.
#[test]
fn garbage_before_the_durable_point_is_refused() {
    let mut ops: Vec<_> = (0..4).map(|id| source_op(id, &source(id))).collect();
    ops.push(marker(4));
    ops.push(delete_op(1));
    ops.push(marker(4));
    // Something behind the last marker in each file, so that the damage is in the middle.
    ops.push(delete_op(2));
    for garbage in GARBAGE {
        let (dir, _, tails) = with_a_tail("garbage_files", &ops[..7], 0);
        std::fs::remove_dir_all(&dir).unwrap();
        for (path, _) in &tails {
            let (dir, generation) = generation_of("garbage_before", manifest(4), ops.clone());
            let path = generation.join(path.file_name().unwrap());
            // The first frame, behind the header that the sources have.
            let bytes = std::fs::read(&path).unwrap();
            let start = if path.ends_with("sources.wal") { 8 } else { 0 };
            let length = u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap());
            damage(&path, start..start + 8 + length as usize, garbage);
            let before = bytes_of(&generation);
            let refusal = cut(&generation, 4).unwrap_err();
            assert_eq!(refusal.kind(), io::ErrorKind::InvalidData, "{refusal}");
            let refusal = refusal.to_string();
            assert!(refusal.contains("nothing is cut"), "{refusal}");
            assert_eq!(bytes_of(&generation), before);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }
}

/// The rows of an orderly stop are confirmed by its note.
#[test]
fn garbage_in_the_rows_that_a_stop_has_kept_is_refused() {
    for garbage in GARBAGE {
        for is_kept in [true, false] {
            let (dir, generation) =
                generation_of("garbage_kept", manifest(1), rows_and_a_tail()[..5].to_vec());
            let held = || read_manifest(&generation).unwrap();
            let mut writer = WalWriter::resume(&generation, held()).unwrap();
            writer.append(add_op(4)).unwrap();
            writer.keep_for_the_next_start(5).unwrap();
            let bucket = bucket_path(&generation, 0);
            let length = || std::fs::metadata(&bucket).unwrap().len() as usize;
            let kept = length();
            writer.append(add_op(5)).unwrap();
            writer.flush().unwrap();
            drop(writer);
            let range = match is_kept {
                true => kept - 4..kept,
                false => kept..length(),
            };
            damage(&bucket, range, garbage);
            let before = bytes_of(&generation);
            let cut = cut_to_durable_point(&generation, &held(), 4, || Box::new(Unknown));
            if is_kept {
                let refusal = cut.map(drop).unwrap_err().to_string();
                assert!(refusal.contains("nothing is cut"), "{refusal}");
                assert_eq!(bytes_of(&generation), before);
            } else {
                let (recovery, rows) = cut.unwrap();
                assert!(recovery.damage.is_some());
                assert!(rows.is_some());
            }
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }
}

/// An error of the disk can be gone with the next try, so it ends no file.
#[test]
fn a_file_that_cannot_be_read_now_is_not_cut() {
    let (dir, generation, tails) = with_a_tail("unreadable", &rows_and_a_tail(), 5);
    let (path, _) = &tails[0];
    std::fs::remove_file(path).unwrap();
    // It opens, and no read of it works.
    std::fs::create_dir(path).unwrap();
    let left: Vec<_> = (tails[1..].iter())
        .map(|(path, _)| (path, std::fs::read(path).unwrap()))
        .collect();
    let error = cut(&generation, 4).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::IsADirectory, "{error}");
    for (path, bytes) in left {
        assert_eq!(std::fs::read(path).unwrap(), bytes);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The files of a shard in which these rows are deleted.
struct Deleted(&'static [u64]);

impl HeldRows for Deleted {
    fn is_renumbered(&self) -> bool {
        false
    }

    fn has_document(&mut self, _: u64, _: &AddDocumentsRequest) -> bool {
        true
    }

    fn has_vector(&mut self, _: u64, _: &[f32]) -> bool {
        true
    }

    fn is_deleted(&self, slot: u64) -> bool {
        self.0.contains(&slot)
    }

    fn deleted(&self) -> io::Result<Vec<u64>> {
        Ok(self.0.to_vec())
    }

    fn is_bound_by(&self, _: &crate::pb::wal::LoggedBinding) -> bool {
        true
    }
}

/// Damage the last marker, of a flush that confirmed only `retires`, and open the log over
/// files that have these rows deleted.
fn without_the_last_marker(
    started_over: u64,
    retires: wal_record::Op,
    has_length: bool,
    deleted: &'static [u64],
) -> io::Result<u64> {
    let mut manifest = manifest(4);
    let rows = if started_over > 0 { 0 } else { 4 };
    manifest.preexisting_documents = started_over;
    manifest.slot_offset = 0;
    let mut ops: Vec<_> = (0..rows).map(add_op).collect();
    ops.extend([delete_op(0), marker(4)]);
    let sealed = ops.len();
    ops.push(retires);
    let (dir, generation) = generation_of("marker_gone", manifest, ops);
    let markers = markers_path(&generation);
    let length = std::fs::metadata(&markers).unwrap().len() as usize;
    let mut writer = WalWriter::resume(&generation, read_manifest(&generation).unwrap()).unwrap();
    writer.append(marker(4)).unwrap();
    writer.flush().unwrap();
    drop(writer);
    let mut bytes = std::fs::read(&markers).unwrap();
    match has_length {
        // A longer frame than the file has looks half written.
        true => bytes[length + 1] ^= 1,
        false => *bytes.last_mut().unwrap() ^= 1,
    }
    std::fs::write(&markers, bytes).unwrap();
    let before = bytes_of(&generation);
    let held = read_manifest(&generation).unwrap();
    let cut = cut_to_durable_point(&generation, &held, 4, || Box::new(Deleted(deleted)));
    if cut.is_err() {
        assert_eq!(bytes_of(&generation), before);
    }
    std::fs::remove_dir_all(&dir).unwrap();
    cut.map(|(recovery, _)| {
        assert_eq!(recovery.fence_clock as usize, sealed);
        recovery.fence_clock
    })
}

/// The marker before it names the same number of rows. The files got the delete behind the
/// flush, so they show that it was confirmed: the log may not lose it.
#[test]
fn a_delete_that_the_files_have_is_not_cut() {
    let replaced = wal_record::Op::Replacement(crate::pb::wal::LoggedReplacement {
        old_doc_id: 1,
        new_doc_id: 3,
    });
    for retires in [delete_op(1), replaced] {
        for has_length in [false, true] {
            // Rows from before the log can have been deleted before it, too.
            for started_over in [0, 4] {
                let open = |deleted| {
                    without_the_last_marker(started_over, retires.clone(), has_length, deleted)
                };
                let label = format!("{retires:?} {has_length} {started_over}");
                let refusal = open(&[0, 1]).unwrap_err().to_string();
                assert!(refusal.contains("row 1 is deleted"), "{label}: {refusal}");
                assert!(refusal.contains("Nothing is cut"), "{label}: {refusal}");
                // The flush didn't get that far, so nobody was told.
                open(&[0]).unwrap();
                let other = open(&[0, 2]);
                assert_eq!(other.is_ok(), started_over > 0, "{label}: {other:?}");
            }
        }
    }
}

/// What a stop kept is in the log still, whether the files have it or not.
#[test]
fn a_replacement_that_a_stop_has_kept_is_not_missed() {
    let ops = rows_and_a_tail()[..5].to_vec();
    let mut manifest = manifest(1);
    manifest.slot_offset = 0;
    let (dir, generation) = generation_of("kept_replacement", manifest, ops);
    let held = || read_manifest(&generation).unwrap();
    let mut writer = WalWriter::resume(&generation, held()).unwrap();
    writer.append(add_op(4)).unwrap();
    let replaced = crate::pb::wal::LoggedReplacement {
        old_doc_id: 2,
        new_doc_id: 4,
    };
    writer
        .append(wal_record::Op::Replacement(replaced))
        .unwrap();
    writer.keep_for_the_next_start(5).unwrap();
    writer.append(add_op(5)).unwrap();
    writer.flush().unwrap();
    drop(writer);
    let cut = cut_to_durable_point(&generation, &held(), 4, || Box::new(Deleted(&[2])));
    assert!(cut.unwrap().1.is_some());
    std::fs::remove_dir_all(&dir).unwrap();
}
