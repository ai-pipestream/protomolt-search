//! Directory and file layout of a WAL.

use std::io;
use std::path::{Path, PathBuf};

use super::manifest::read_manifest;
use super::newest::{is_missing, last_known};

/// The on-disk format version (manifest `format_version`). Every
/// generation is written at this version, whether or not it carries
/// retained multi-resolution vector tiers; any other version is refused.
/// Version 10 is the first whose flush markers name the rows they seal,
/// which a reopen needs to find where the log's durable records end.
pub const FORMAT_VERSION: u32 = 10;

/// The WAL directory of a shard: `<index path>.wal/`.
pub fn wal_dir(index_path: &Path) -> PathBuf {
    let mut p = index_path.as_os_str().to_owned();
    p.push(".wal");
    PathBuf::from(p)
}

/// The directory of one generation inside a WAL directory.
pub fn gen_dir(wal_dir: &Path, generation: u64) -> PathBuf {
    wal_dir.join(format!("gen-{generation:06}"))
}

/// The bucket file for `bucket` inside a generation directory.
pub fn bucket_path(gen_dir: &Path, bucket: u32) -> PathBuf {
    gen_dir.join(format!("bucket-{bucket:03}.wal"))
}

/// The marker log inside a generation directory.
pub fn markers_path(gen_dir: &Path) -> PathBuf {
    gen_dir.join("markers.wal")
}

/// The manifest path inside a generation directory.
pub fn manifest_path(gen_dir: &Path) -> PathBuf {
    gen_dir.join("manifest.toml")
}

/// Parse a generation directory name (`gen-000042`) back into its number.
pub(super) fn parse_gen_name(name: &str) -> Option<u64> {
    name.strip_prefix("gen-")?.parse().ok()
}

/// Parse a bucket filename (`bucket-007.wal`) back into its index.
pub(super) fn parse_bucket_name(name: &str) -> Option<u32> {
    name.strip_prefix("bucket-")?
        .strip_suffix(".wal")?
        .parse()
        .ok()
}

/// The number of a generation that an older version gave up (`gen-000042.broken`).
fn parse_lost_name(name: &str) -> Option<u64> {
    let (generation, rest) = name.split_once('.')?;
    rest.starts_with("broken")
        .then(|| parse_gen_name(generation))
        .flatten()
}

/// The generation that a shard's log was in last.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewestGen {
    pub generation: u64,
    pub dir: PathBuf,
    /// Whether the shard gave it up and went on without a log. What it did after that is
    /// in no log, so neither this one nor an older one describes the shard.
    pub is_lost: bool,
}

/// The newest generation in a WAL directory, if any, also when it is lost. A number that
/// has been used again after a loss is that of the live one.
///
/// An error if a live log is beside a newer lost one and can be what the shard went on in
/// after the loss: older versions did that, in the log before it as well as in a new one
/// with the first number. Also an error if only an older log is there than the one that was
/// the shard's last. Without any live log that one is lost.
pub fn newest_gen(wal_dir: &Path) -> io::Result<Option<NewestGen>> {
    let entries = match std::fs::read_dir(wal_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut newest: Option<NewestGen> = None;
    let mut live: Option<NewestGen> = None;
    let mut lost = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let live_number = parse_gen_name(&name);
        let Some(generation) = live_number.or_else(|| parse_lost_name(&name)) else {
            continue;
        };
        let one = NewestGen {
            generation,
            dir: entry.path(),
            is_lost: live_number.is_none(),
        };
        let rank = |it: &NewestGen| (it.generation, !it.is_lost);
        let is_newer =
            |than: &Option<NewestGen>| than.as_ref().is_none_or(|it| rank(it) < rank(&one));
        if !one.is_lost && is_newer(&live) {
            live = Some(one.clone());
        }
        if one.is_lost {
            lost.push(one.dir.clone());
        }
        if is_newer(&newest) {
            newest = Some(one);
        }
    }
    let last = last_known(wal_dir)?;
    let is_there = |last: u64| newest.as_ref().is_some_and(|it| it.generation >= last);
    let noted = last.as_ref().map(|last| last.generation);
    if let Some(generation) = noted.filter(|last| !is_there(*last)) {
        return match live {
            Some(live) => Err(is_missing(wal_dir, generation, &live.dir)),
            None => Ok(Some(NewestGen {
                generation,
                dir: gen_dir(wal_dir, generation),
                is_lost: true,
            })),
        };
    }
    match (&newest, &live) {
        (Some(it), Some(live)) if it.is_lost => {
            let older = last.map_or_else(Vec::new, |last| last.older);
            match is_continued(&live.dir, &older, &lost) {
                true => Ok(newest),
                false => Err(may_be_the_log(&live.dir, &it.dir)),
            }
        }
        _ => Ok(newest),
    }
}

/// Whether the log in `live` was over before those in `lost`, and has no record since: a log
/// that is opened again takes another id with its next record. The shard has written down
/// which were `older`, or one of the lost logs says that it took over from this one.
fn is_continued(live: &Path, older: &[String], lost: &[PathBuf]) -> bool {
    let id = read_manifest(live).map_or_else(|_| String::new(), |it| it.log_id);
    let names_it = |lost: &PathBuf| {
        let Ok(lost) = read_manifest(lost) else {
            return false;
        };
        // It may have had nothing of the live one to take in.
        let began_after = lost.after_loss.as_ref().is_some_and(|it| it.log_id == id);
        began_after || lost.passed_through().iter().any(|log| log.log_id == id)
    };
    !id.is_empty() && (older.contains(&id) || lost.iter().any(names_it))
}

fn may_be_the_log(live: &Path, lost: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "{} is a log, and {} is a newer one that the shard gave up after a failure. An \
             older version can have gone on in the first one after that, so nothing is opened \
             or changed. The shard's log is the one whose files were written last: move the \
             folder of the other one out of the WAL directory, keep it, and start again. If the \
             first one is it, remove newest-log.toml there too",
            live.display(),
            lost.display()
        ),
    )
}

/// The directory of the shard's log, if there is one. A lost log is an error that names it:
/// an older generation beside it is not the shard's log either.
pub fn latest_gen(wal_dir: &Path) -> io::Result<Option<(u64, PathBuf)>> {
    match newest_gen(wal_dir)? {
        None => Ok(None),
        Some(newest) if newest.is_lost => Err(is_no_log(&newest.dir)),
        Some(newest) => Ok(Some((newest.generation, newest.dir))),
    }
}

/// Whether `dir` is a generation that its shard gave up.
pub fn is_lost_gen(dir: &Path) -> bool {
    let name = dir.file_name().map(|name| name.to_string_lossy());
    name.is_some_and(|name| parse_lost_name(&name).is_some())
}

pub fn is_no_log(lost: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "{} is a log that its shard gave up after a failure; the shard went on without it, \
             so neither it nor an older one has every record. Start the shard's node once: it \
             begins a new log over the rows that the shard has",
            lost.display()
        ),
    )
}
