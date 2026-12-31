//! The number of the log that a shard was in last, kept beside its logs.
//!
//! A compaction and an image leave the log before theirs in its folder, and that one has
//! other rows under the same numbers. When somebody moves the newest folder away, it would
//! be the newest one there. The shard must not go on in it: its deletes would hit rows of
//! today.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use super::layout::{gen_dir, parse_gen_name};
use super::manifest::read_manifest;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Newest {
    pub(super) generation: u64,
    /// The ids of the logs with a lower number when this one took over. One that takes a
    /// record later gets another id.
    #[serde(default)]
    pub(super) older: Vec<String>,
}

fn place(wal_dir: &Path) -> PathBuf {
    wal_dir.join("newest-log.toml")
}

/// The generation that was the shard's log last. `None` in a WAL directory that an older
/// version wrote.
pub(super) fn last_known(wal_dir: &Path) -> io::Result<Option<Newest>> {
    let place = place(wal_dir);
    let text = match std::fs::read_to_string(&place) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        text => text?,
    };
    let newest = toml::from_str(&text).map_err(|error| {
        let why = format!(
            "{}: {error}. It has the number of the shard's newest log, as `generation = 3` for \
             gen-000003: write that into it",
            place.display()
        );
        io::Error::new(io::ErrorKind::InvalidData, why)
    })?;
    Ok(Some(newest))
}

/// Keep that `generation` is the shard's log. It must be in its place for good:
/// nothing takes this back.
pub fn remember(wal_dir: &Path, generation: u64) {
    let kept = last_known(wal_dir).and_then(|known| match known {
        Some(known) if known.generation >= generation => Ok(()),
        _ => write(wal_dir, generation),
    });
    // The log is the shard's also without the note, and a full disk is no reason to stop.
    if let Err(error) = kept {
        eprintln!(
            "wal: that {} is the newest log could not be written down: {error}. Until a start \
             can do so, an older log is taken for the shard's if that folder is moved away",
            gen_dir(wal_dir, generation).display()
        );
    }
}

fn write(wal_dir: &Path, generation: u64) -> io::Result<()> {
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let count = COUNT.fetch_add(1, Ordering::Relaxed);
    let place = place(wal_dir);
    let staged = wal_dir.join(format!(
        "newest-log.toml.tmp.{}.{count}",
        std::process::id()
    ));
    let mut older = Vec::new();
    for entry in std::fs::read_dir(wal_dir)? {
        let entry = entry?;
        let number = parse_gen_name(&entry.file_name().to_string_lossy());
        if number.is_some_and(|number| number < generation) {
            // One that can't be read is not passed over later.
            older.extend(read_manifest(&entry.path()).map(|it| it.log_id));
        }
    }
    let text = toml::to_string(&Newest { generation, older }).map_err(io::Error::other)?;
    let written = (|| {
        let mut file = std::fs::File::create(&staged)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&staged, &place)
    })();
    written.inspect_err(|_: &io::Error| drop(std::fs::remove_file(&staged)))?;
    crate::postings::fsync_parent(&place)
}

/// The log of `generation` was the shard's last, and only the older one in `older` is there.
pub(super) fn is_missing(wal_dir: &Path, generation: u64, older: &Path) -> io::Error {
    let missing = gen_dir(wal_dir, generation);
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "the shard's log was {} last, and that folder is gone. {} is an older one, whose \
             row numbers can mean other rows, so nothing is opened or changed. Put the folder \
             back. To start a new log over the rows that the shard's files hold, name it {}, \
             or make an empty folder of that name if it is lost. Remove {} only if {} is \
             the shard's log all the same: the shard's files are a backup from its time, or an \
             older version of this program went on in it",
            missing.display(),
            older.display(),
            missing.with_extension("broken").display(),
            place(wal_dir).display(),
            older.display()
        ),
    )
}
