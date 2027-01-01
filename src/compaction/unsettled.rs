//! What a start does about a commit, or a rollback, that a stop cut short while the
//! removal of its marker was settled.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::postings::fsync_parent;
use crate::segments::SegmentCatalog;

use super::marker_path;
use super::recovery::{retire_segment, CommitMarker};
use super::rollback::{entry_present, parse_marker};
use super::settlement::{
    retry_interrupted, settlement_path, stopped_by, unresolved, DISK_ERROR, NEVER_WRITTEN,
    NO_ERROR_SO_FAR,
};

/// Finish what a stop cut short while a marker's removal was settled. With the
/// marker still there nothing was removed, and the marker is left for
/// [`super::recover_interrupted`]. With the marker gone the commit, or the rollback,
/// had ended, and only its files are left to clear away. Everything that either
/// needs was on disk before the settlement file was made, so no row is missing.
///
/// Refuses, having removed nothing, when the disk reported an error before the stop
/// or reports one now, and for a file that no stop leaves.
pub(crate) fn settle(index: &Path) -> Result<(), String> {
    let path = settlement_path(index);
    if !entry_present(&path)? {
        return Ok(());
    }
    let refused = |why: String| unresolved(&path, &why);
    let text = fs::read(&path).map_err(|error| refused(error.to_string()))?;
    let marker_is_there = entry_present(&marker_path(index))?;
    let ended = ended_cutover(&path, &text, marker_is_there).map_err(refused)?;
    let confirmed = confirm(&path).and_then(|()| {
        if let Some(marker) = &ended {
            retire_replaced(index, marker)?;
        }
        retry_interrupted(|| fs::remove_file(&path))?;
        retry_interrupted(|| fsync_parent(&path))
    });
    confirmed.map_err(|error| stopped_by(&path, &error))?;
    eprintln!(
        "compaction: {} was left by a stop; the cutover it describes {}",
        path.display(),
        match ended {
            Some(_) => "had ended",
            None => "is rolled back",
        }
    );
    Ok(())
}

/// The cutover that `text`, the settlement file, describes if its marker is gone for
/// good, and none if the marker is still there. An error says why it can't be known.
fn ended_cutover(
    path: &Path,
    text: &[u8],
    marker_is_there: bool,
) -> Result<Option<CommitMarker>, String> {
    match text.first() {
        Some(&NO_ERROR_SO_FAR) => {}
        // Cut short before its first byte was on disk, so before the removal.
        None | Some(&NEVER_WRITTEN) if marker_is_there => {}
        Some(&DISK_ERROR) => return Err("the disk reported an error".into()),
        _ => return Err("it doesn't say whether the disk reported an error".into()),
    }
    match marker_is_there {
        true => Ok(None),
        false => parse_marker(path, text).map(Some),
    }
}

/// Have the disk confirm the names in the folder of `path` as they are now. A sync
/// alone doesn't show that: after one that failed the next can succeed though
/// nothing was written, since the error was told already, to a process that may have
/// died with it. So the folder gets a new name first. A file system whose journal
/// has failed refuses that.
fn confirm(path: &Path) -> io::Result<()> {
    let mut probe = path.as_os_str().to_owned();
    probe.push(".probe");
    let probe = PathBuf::from(probe);
    // An earlier start that was stopped here left its own.
    match retry_interrupted(|| fs::remove_file(&probe)) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    let mut file = retry_interrupted(|| fs::File::create_new(&probe))?;
    file.write_all(b"probe")?;
    #[cfg(test)]
    crate::disk_watch::syncing(&probe);
    retry_interrupted(|| file.sync_all())?;
    retry_interrupted(|| fsync_parent(&probe))?;
    retry_interrupted(|| fs::remove_file(&probe))
}

/// Remove the segments that the ended cutover replaced. After a rollback the list of
/// segments names them again, and they stay.
fn retire_replaced(index: &Path, marker: &CommitMarker) -> io::Result<()> {
    let root = crate::node::segments_root(index);
    let Some(live) = SegmentCatalog::read_manifest(&root).map_err(io::Error::other)? else {
        return Ok(());
    };
    for id in &marker.replaced_segments {
        if !live
            .segments
            .iter()
            .any(|segment| segment.segment_id == *id)
        {
            retire_segment(&root, id);
        }
    }
    Ok(())
}
