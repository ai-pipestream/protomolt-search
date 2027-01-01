//! A shard opens by itself after a stop at the end of a compaction, while the
//! removal of its marker was settled, and only refuses when the disk had an error.

use std::sync::{Arc, Mutex};

use super::publishing::{for_both, sorted, Shard};
use super::staged_crash::copy_directory;
use super::walless_fixture::served_texts;
use super::*;
use crate::compaction::settle;
use crate::compaction::settlement::{settlement_path, stopped_by};
use crate::disk_watch::watched;

/// The marker and the settlement file, each with its bytes if it is there.
type Names = [Option<Vec<u8>>; 2];

fn names(index_path: &Path) -> Names {
    [marker_path(index_path), settlement_path(index_path)].map(|path| std::fs::read(path).ok())
}

fn set_names(index_path: &Path, names: &Names) {
    let paths = [marker_path(index_path), settlement_path(index_path)];
    for (path, bytes) in paths.iter().zip(names) {
        let _ = std::fs::remove_file(path);
        if let Some(bytes) = bytes {
            std::fs::write(path, bytes).unwrap();
        }
    }
}

/// Copies of a shard's directory at every wait of `work` for the disk: as a killed
/// process leaves it, and as a machine does that lost what was not confirmed of the
/// two names, of which the disk has `confirmed` before the work, with nothing or with
/// zeros in a file whose contents were not confirmed.
fn stopped_at_each_wait<T>(
    index_path: &Path,
    mut confirmed: Names,
    work: impl FnOnce() -> T,
) -> (Vec<PathBuf>, T) {
    let taken = Arc::new(Mutex::new(Vec::new()));
    let (copies, index) = (Arc::clone(&taken), index_path.to_path_buf());
    let settling = settlement_path(index_path);
    let result = watched(
        move |path| {
            let directory = index.parent().unwrap();
            let now = names(&index);
            let length = std::fs::metadata(&settling).map_or(0, |file| file.len() as usize);
            let unwritten = match path == settling {
                true => vec![Vec::new(), vec![0; length]],
                false => vec![Vec::new()],
            };
            let lost = unwritten.iter().map(|text| Some((&confirmed, text)));
            for lost in std::iter::once(None).chain(lost) {
                let mut copies = copies.lock().unwrap();
                let copy = directory.with_extension(format!("stopped-{}", copies.len()));
                copy_directory(directory, &copy).unwrap();
                let index = copy.join(index.file_name().unwrap());
                if let Some((lost, text)) = lost {
                    set_names(&index, lost);
                    if path == settling {
                        std::fs::write(settlement_path(&index), text).unwrap();
                    }
                }
                copies.push(copy);
            }
            if path == directory {
                confirmed = now;
            }
        },
        work,
    );
    let copies = std::mem::take(&mut *taken.lock().unwrap());
    (copies, result)
}

/// The shard in `copy` opens with `rows`.
fn assert_opens(shard: &Shard, copy: &Path, rows: &[String]) {
    let index_path = copy.join(shard.index_path.file_name().unwrap());
    let node = shard.open_in(copy);
    assert_eq!(sorted(served_texts(&node)), rows, "{}", copy.display());
    assert_eq!(names(&index_path), [None, None], "{}", copy.display());
    drop(node);
}

/// No segment is in `copy` that the live list does not name.
fn assert_no_other_segments(shard: &Shard, copy: &Path) {
    let index_path = copy.join(shard.index_path.file_name().unwrap());
    let root = crate::node::segments_root(&index_path);
    let listed = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    let mut on_disk: Vec<_> = std::fs::read_dir(root.join("segments"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let mut listed: Vec<_> = listed
        .segments
        .into_iter()
        .map(|it| it.segment_id)
        .collect();
    on_disk.sort();
    listed.sort();
    assert_eq!(on_disk, listed, "{}", copy.display());
}

/// Every wait from the marker's landing to the flush's answer, in both ways to stop.
/// The stops while the removal was settled are played once more, each with a stop at
/// every wait of the start that clears them up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_at_any_wait_of_a_compaction_leaves_a_shard_that_opens() {
    for_both("stopped-while-settling", |shard| {
        let rows = sorted(served_texts(&shard.node));
        let (copies, answer) =
            stopped_at_each_wait(&shard.index_path, names(&shard.index_path), || {
                cutover_lock::compact(&shard.node)
            });
        answer.unwrap();
        let (mut ended, mut not_ended) = (0, 0);
        for copy in copies {
            let index_path = copy.join(shard.index_path.file_name().unwrap());
            let [marker, settling] = names(&index_path);
            if settling.is_some() {
                // A process can be killed before the disk has confirmed that the marker is
                // gone. Until the start has that, a machine that stops can bring it back.
                let text = settling.as_ref().and_then(|it| it.get(1..));
                let on_disk = marker.clone().or(text.map(Vec::from));
                let (again, settled) =
                    stopped_at_each_wait(&index_path, [on_disk, settling.clone()], || {
                        settle(&index_path)
                    });
                settled.unwrap();
                assert_eq!(names(&index_path), [marker.clone(), None]);
                assert_eq!(again.len(), 6, "a new name, its folder, and the removal");
                for copy in again {
                    assert_opens(&shard, &copy, &rows);
                    assert_no_other_segments(&shard, &copy);
                    std::fs::remove_dir_all(copy).unwrap();
                }
                match marker {
                    Some(_) => not_ended += 1,
                    None => ended += 1,
                }
            }
            assert_opens(&shard, &copy, &rows);
            if settling.is_some() {
                assert_no_other_segments(&shard, &copy);
            }
            std::fs::remove_dir_all(copy).unwrap();
        }
        assert!(ended >= 2, "{ended} stops behind the removal");
        assert!(not_ended >= 2, "{not_ended} stops before it");
        shard.remove();
    })
    .await;
}

/// A disk that confirms a folder after it failed to write it has the old name still.
/// So the folder gets a new name first, whose file is synced before the folder is,
/// and a start that can't give it one refuses and removes nothing.
#[test]
fn a_start_has_the_folder_written_anew_before_it_trusts_the_disk() {
    let (directory, index_path) = shard_left_settling("anew", b" ");
    let settling = settlement_path(&index_path);
    let probe_beside = |settling: &Path| PathBuf::from(format!("{}.probe", settling.display()));
    let probe = probe_beside(&settling);
    let waits = Arc::new(Mutex::new(Vec::new()));
    let (seen, of_settling, of_probe) = (Arc::clone(&waits), settling.clone(), probe.clone());
    let look = move |path: &Path| {
        let there = (of_settling.exists(), of_probe.exists());
        seen.lock().unwrap().push((path.to_path_buf(), there));
    };
    watched(look, || settle(&index_path)).unwrap();
    let expected = [
        (probe.clone(), (true, true)),
        (directory.clone(), (true, true)),
        (directory.clone(), (false, false)),
    ];
    assert_eq!(*waits.lock().unwrap(), expected);
    std::fs::remove_dir_all(&directory).unwrap();

    let (directory, index_path) = shard_left_settling("anew", b" ");
    std::fs::create_dir(probe_beside(&settlement_path(&index_path))).unwrap();
    let before = names(&index_path);
    let refusal = settle(&index_path).unwrap_err();
    assert!(refusal.contains("is unresolved"), "{refusal}");
    assert_eq!(names(&index_path), before);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A reported error refuses, whatever the disk says now, and so does a file that no
/// stop leaves.
#[test]
fn a_noted_disk_error_and_an_unknown_file_refuse() {
    for (text, with_marker, why) in [
        (b"!{}".as_slice(), true, "the disk reported an error"),
        (b"!{}", false, "the disk reported an error"),
        (b"{}", true, "doesn't say whether"),
        (b"{}", false, "doesn't say whether"),
        (b"", false, "doesn't say whether"),
        (b"\0\0", false, "doesn't say whether"),
        (b" ", false, "is unreadable"),
        (b" {\"format\": 99}", false, "has format 99"),
    ] {
        let (directory, index_path) = shard_left_settling("unknown", b"");
        std::fs::write(settlement_path(&index_path), text).unwrap();
        if with_marker {
            std::fs::write(marker_path(&index_path), b"{}").unwrap();
        }
        let before = names(&index_path);
        let refusal = settle(&index_path).unwrap_err();
        assert!(refusal.contains(why), "{why}: {refusal}");
        assert_eq!(names(&index_path), before);
        assert_eq!(
            std::fs::read_dir(&directory).unwrap().count(),
            1 + usize::from(with_marker)
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
}

/// A disk without room has lost nothing, so the refusal asks for room and not for other
/// storage.
#[test]
fn a_start_on_a_full_disk_asks_for_room() {
    use std::io::{Error, ErrorKind};
    for (kind, asks_for_room) in [
        (ErrorKind::StorageFull, true),
        (ErrorKind::QuotaExceeded, true),
        (ErrorKind::ReadOnlyFilesystem, false),
        (ErrorKind::Other, false),
    ] {
        let refusal = stopped_by(Path::new("shard.settling"), &Error::from(kind));
        assert_eq!(refusal.contains("make room"), asks_for_room, "{refusal}");
        assert_ne!(refusal.contains("offline"), asks_for_room, "{refusal}");
    }
}

/// A folder with the settlement file of a whole marker behind `first`, and no marker.
fn shard_left_settling(label: &str, first: &[u8]) -> (PathBuf, PathBuf) {
    let directory = walless_fixture::temp_shard_dir(label);
    let index_path = directory.join("shard.tv");
    let marker = crate::compaction::recovery::CommitMarker {
        format: crate::compaction::MARKER_FORMAT,
        old_wal_generation: 0,
        new_wal_generation: 0,
        walless: true,
        work_dir: default_work_dir(&index_path),
        staged_segments: Vec::new(),
        replaced_segments: Vec::new(),
        live_docs_kept: false,
        manifest_kept: false,
    };
    let mut text = first.to_vec();
    serde_json::to_writer(&mut text, &marker).unwrap();
    std::fs::write(settlement_path(&index_path), text).unwrap();
    (directory, index_path)
}
