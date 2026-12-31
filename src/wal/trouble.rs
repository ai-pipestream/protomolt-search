//! Why a log takes no record at the moment.

use std::fs::File;
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::SystemTime;

#[cfg(test)]
use super::faults::{self, Step};
use crate::pb::{LogState, LogTrouble};

/// What a try writes: with less room than this, the next writes would fail again.
const TRIED_BYTES: usize = 64 << 10;

/// Write, sync and remove a file in `dir`.
pub(crate) fn try_disk(dir: &Path) -> io::Result<()> {
    let path = dir.join("tried");
    let tried = write_and_sync(&path);
    match std::fs::remove_file(&path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => tried.and(Err(error)),
        _ => tried,
    }
}

fn write_and_sync(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    faults::before_open(path)?;
    let mut file = File::create(path)?;
    let bytes = [0; TRIED_BYTES];
    #[cfg(test)]
    faults::before_write(&mut file, &bytes)?;
    file.write_all(&bytes)?;
    #[cfg(test)]
    faults::before(Step::Sync, &file)?;
    file.sync_all()
}

/// What keeps a log from taking records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CannotLog {
    pub since: SystemTime,
    pub cause: String,
    /// Whether records are gone, so that no later try can cure it.
    pub is_lost: bool,
}

impl CannotLog {
    /// For how long, and one second at least.
    pub(crate) fn seconds(&self) -> u64 {
        self.since.elapsed().map_or(1, |it| it.as_secs().max(1))
    }
}

impl From<CannotLog> for LogTrouble {
    fn from(trouble: CannotLog) -> Self {
        let since = trouble.since.duration_since(SystemTime::UNIX_EPOCH);
        let state = match trouble.is_lost {
            true => LogState::Lost,
            false => LogState::CannotWrite,
        };
        Self {
            state: state.into(),
            since_unix_ms: since.map_or(0, |it| it.as_millis() as u64),
            cause: trouble.cause,
        }
    }
}

/// The state that a log's writer shares with the syncs that run without the shard's lock.
#[derive(Default)]
pub(crate) struct Trouble {
    now: Mutex<Option<CannotLog>>,
    /// Whether a sync of one of the files has failed.
    has_distrusted: AtomicBool,
}

impl Trouble {
    pub(crate) fn now(&self) -> Option<CannotLog> {
        self.now.lock().expect("trouble lock").clone()
    }

    /// Note `error` of a step of the log in `dir`. The first one stands until the log goes on.
    pub(super) fn began(&self, dir: &Path, what: &str, error: &io::Error) {
        let mut now = self.now.lock().expect("trouble lock");
        if now.is_some() {
            return;
        }
        let cause = format!("{what} {}: {error}", dir.display());
        eprintln!(
            "wal: {cause}; this shard takes no write until its log does, and tries by itself"
        );
        *now = Some(CannotLog {
            since: SystemTime::now(),
            cause,
            is_lost: false,
        });
    }

    /// Note that records of the log in `dir` are gone.
    pub(super) fn is_lost(&self, dir: &Path, error: &io::Error) {
        let mut now = self.now.lock().expect("trouble lock");
        if now.as_ref().is_some_and(|it| it.is_lost) {
            return;
        }
        let cause = format!(
            "records of {} did not reach the disk and can't be read back: {error}",
            dir.display()
        );
        eprintln!(
            "wal: {cause}; this shard takes no write any more. Start it again: it goes on from \
             the last flush, and a copy that has more can take over"
        );
        let since = now.take().map_or_else(SystemTime::now, |it| it.since);
        *now = Some(CannotLog {
            since,
            cause,
            is_lost: true,
        });
    }

    /// The log has taken what it was given.
    pub(super) fn is_over(&self, dir: &Path) {
        if self.has_distrusted() {
            return;
        }
        let mut now = self.now.lock().expect("trouble lock");
        if now.as_ref().is_some_and(|it| !it.is_lost) {
            *now = None;
            eprintln!("wal: {} takes records again", dir.display());
        }
    }

    pub(super) fn distrust(&self) {
        self.has_distrusted.store(true, Ordering::Release);
    }

    pub(super) fn trust(&self) {
        self.has_distrusted.store(false, Ordering::Release);
    }

    pub(super) fn has_distrusted(&self) -> bool {
        self.has_distrusted.load(Ordering::Acquire)
    }
}
