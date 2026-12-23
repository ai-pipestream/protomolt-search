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
