//! Whole-generation reads of a log whose marker file cannot be examined.

use super::*;

/// A generation with records in its bucket files and `markers.wal`
/// replaced by a link to itself: every stat and open of it fails, and not
/// with "not found".
#[cfg(unix)]
fn generation_with_unreadable_markers(tag: &str) -> (PathBuf, PathBuf) {
    let dir = tempdir(tag);
    let mut writer = WalWriter::create(&dir, manifest(4)).unwrap();
    for id in 0..6u64 {
        writer.append(add_op(id)).unwrap();
    }
    writer.flush().unwrap();
    drop(writer);
    let generation = gen_dir(&dir, 0);
    let markers = markers_path(&generation);
    std::fs::remove_file(&markers).unwrap();
    std::os::unix::fs::symlink(&markers, &markers).unwrap();
    (dir, generation)
}

#[cfg(unix)]
fn assert_names_the_link_loop(error: &io::Error) {
    assert_eq!(
        error.raw_os_error(),
        Some(libc::ELOOP),
        "the read reports the marker file's own error: {error}"
    );
}

#[cfg(unix)]
#[test]
fn a_whole_read_fails_on_a_marker_file_it_cannot_examine() {
    let (dir, generation) = generation_with_unreadable_markers("markers_loop_read");
    let error = read_clocked_records(&generation, 0).unwrap_err();
    assert_names_the_link_loop(&error);
    std::fs::remove_dir_all(&dir).ok();
}

#[cfg(unix)]
#[test]
fn a_tail_fails_on_a_marker_file_it_cannot_examine() {
    let (dir, generation) = generation_with_unreadable_markers("markers_loop_tail");
    let error = ClockedTail::start(&generation, 0)
        .read_through(6)
        .unwrap_err();
    assert_names_the_link_loop(&error);
    std::fs::remove_dir_all(&dir).ok();
}

/// A tail read a few records at a time returns what one read returns, and
/// reads on in files that grow meanwhile, with a frame half written.
#[test]
fn a_tail_read_in_pieces_misses_nothing() {
    let dir = tempdir("tail_pieces");
    let mut writer = WalWriter::create(&dir, manifest(4)).unwrap();
    let generation = gen_dir(&dir, 0);
    for id in 0..40u64 {
        writer.append(add_op(id)).unwrap();
        writer.append(doc_op(id)).unwrap();
    }
    writer.flush().unwrap();
    let all = read_clocked_records(&generation, 5).unwrap();
    let mut tail = ClockedTail::start(&generation, 5);
    assert_eq!(tail.read_some(5, 1).unwrap(), Vec::new());
    let mut read = Vec::new();
    while tail.applied() < 80 {
        let piece = tail.read_some(80, 300).unwrap();
        assert!((1..80).contains(&piece.len()), "{}", piece.len());
        assert_eq!(piece.last().unwrap().clock, tail.applied());
        read.extend(piece);
    }
    assert_eq!(read, all);

    for id in 40..60u64 {
        writer.append(add_op(id)).unwrap();
    }
    writer.flush().unwrap();
    let grown = read_clocked_records(&generation, 80).unwrap();
    // A frame whose end is not written yet, past what is asked for.
    let last = grown.last().unwrap();
    let file = generation_files(&generation)
        .unwrap()
        .into_iter()
        .find(|path| read_all(path).unwrap().contains(last))
        .unwrap();
    let whole = std::fs::read(&file).unwrap();
    std::fs::write(&file, &whole[..whole.len() - 3]).unwrap();
    let mut read = tail.read_some(99, 1).unwrap();
    read.extend(tail.read_through(99).unwrap());
    let error = tail.read_through(100).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    std::fs::write(&file, &whole).unwrap();
    read.extend(tail.read_through(100).unwrap());
    assert_eq!(read, grown);
    assert!(tail.read_some(99, 1).is_err());
    std::fs::remove_dir_all(&dir).ok();
}
