use super::*;
use crate::pb::wal::LoggedBinding;
use std::io::BufWriter;

/// A log whose marker file holds one flush marker that is still buffered.
fn log_with_buffered_marker(tag: &str) -> (PathBuf, WalWriter) {
    let dir = tempdir(tag);
    let mut writer = WalWriter::create(&dir, manifest(4)).unwrap();
    let marker = wal_record::Op::Flush(FlushMarker::default());
    writer.append(marker).unwrap();
    (dir, writer)
}

fn bind() -> wal_record::Op {
    wal_record::Op::Bind(LoggedBinding::default())
}

#[test]
fn a_marker_that_is_not_synced_goes_and_the_ones_before_it_stay() {
    for fault in [MarkerFault::Unwritten, MarkerFault::Unsynced] {
        let (dir, writer) = log_with_buffered_marker("cut_marker");
        FAIL_MARKER_SYNC.with(|fail| fail.set(Some(fault)));
        let error = writer.append_marker_synced(bind()).err().unwrap();
        assert_eq!(error.to_string(), "injected marker sync failure");
        let kept = read_all(&markers_path(&gen_dir(&dir, 0))).unwrap();
        let ops: Vec<_> = kept.into_iter().map(|record| record.op).collect();
        let before = Some(wal_record::Op::Flush(FlushMarker::default()));
        assert_eq!(ops, [before], "{fault:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// A handle that takes neither the record nor the cut: both errors are in
/// the refusal, and the file whose end is not known is named.
#[test]
fn a_marker_file_that_cannot_be_cut_back_is_named() {
    let dir = tempdir("uncut_marker");
    let mut writer = WalWriter::create(&dir, manifest(4)).unwrap();
    let markers = markers_path(&gen_dir(&dir, 0));
    writer.markers.file = BufWriter::new(File::open(&markers).unwrap());
    let error = writer.append_marker_synced(bind()).err().unwrap();
    let error = error.to_string();
    assert!(error.contains("Bad file descriptor"), "{error}");
    let uncut = format!("{} could not be cut back to 0 bytes", markers.display());
    assert!(error.contains(&uncut), "{error}");
    std::fs::remove_dir_all(&dir).unwrap();
}
