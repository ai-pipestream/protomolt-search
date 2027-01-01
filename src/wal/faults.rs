//! Steps of a log that a test lets fail.

use std::fs::File;
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Open,
    /// Half of the bytes get there.
    Write,
    Cut,
    Sync,
    /// Of the folder, behind the new name of a file.
    SyncFolder,
}

thread_local! {
    /// Whether the provider takes no vector on this thread.
    pub(crate) static PROVIDER_REFUSES: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

struct Fault {
    below: PathBuf,
    step: Step,
    /// How many of these steps go through before the first that fails.
    after: usize,
    times: usize,
}

static FAULTS: Mutex<Vec<Fault>> = Mutex::new(Vec::new());

/// Files by their folder and number whose next sync fails.
static UNSYNCABLE: Mutex<Vec<(PathBuf, u64)>> = Mutex::new(Vec::new());

/// Let `times` steps in files below `dir` fail, the ones after the next `after`.
pub(crate) fn fail(dir: &Path, step: Step, after: usize, times: usize) {
    let below = dir.canonicalize().expect("the folder is there");
    let fault = Fault {
        below,
        step,
        after,
        times,
    };
    FAULTS.lock().unwrap().push(fault);
}

/// Let the next sync of each of the log's files in `dir` fail once, as after a moment in
/// which the disk took nothing. Returns how many files there are.
pub(crate) fn fail_every_file(dir: &Path) -> usize {
    let files: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().extension().is_some_and(|it| it == "wal"))
        .map(|entry| entry.metadata().unwrap().ino())
        .collect();
    let count = files.len();
    let dir = dir.canonicalize().expect("the folder is there");
    UNSYNCABLE
        .lock()
        .unwrap()
        .extend(files.into_iter().map(|file| (dir.clone(), file)));
    count
}

fn is_unsyncable(file: &File) -> bool {
    let mut left = UNSYNCABLE.lock().unwrap();
    if left.is_empty() {
        return false;
    }
    let (path, number) = (path_of(file), file.metadata().unwrap().ino());
    let before = left.len();
    left.retain(|(dir, it)| *it != number || !path.starts_with(dir));
    left.len() < before
}

/// Let every step below `dir` go through again. Returns whether one had still to fail.
pub(crate) fn clear(dir: &Path) -> bool {
    let below = dir.canonicalize().expect("the folder is there");
    // A new file can get the number of one that is gone.
    (UNSYNCABLE.lock().unwrap()).retain(|(dir, _)| !dir.starts_with(&below));
    let mut faults = FAULTS.lock().unwrap();
    let left = faults.iter().any(|it| it.below == below);
    faults.retain(|it| it.below != below);
    left
}

fn fails(step: Step, path: &Path) -> bool {
    let mut faults = FAULTS.lock().unwrap();
    let found = (faults.iter_mut()).find(|it| it.step == step && path.starts_with(&it.below));
    let Some(fault) = found else { return false };
    if fault.after > 0 {
        fault.after -= 1;
        return false;
    }
    fault.times -= 1;
    faults.retain(|it| it.times > 0);
    true
}

fn path_of(file: &File) -> PathBuf {
    std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())).unwrap_or_default()
}

fn injected(step: Step) -> io::Error {
    let kind = match step {
        Step::Write => io::ErrorKind::StorageFull,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, format!("injected: {step:?}"))
}

pub(super) fn before(step: Step, file: &File) -> io::Result<()> {
    if step == Step::Sync && is_unsyncable(file) {
        return Err(injected(step));
    }
    if FAULTS.lock().unwrap().is_empty() || !fails(step, &path_of(file)) {
        return Ok(());
    }
    Err(injected(step))
}

pub(super) fn before_open(path: &Path) -> io::Result<()> {
    let Some(dir) = path.parent().and_then(|dir| dir.canonicalize().ok()) else {
        return Ok(());
    };
    match fails(Step::Open, &dir) {
        true => Err(injected(Step::Open)),
        false => Ok(()),
    }
}

pub(super) fn before_folder_sync(dir: &Path) -> io::Result<()> {
    let dir = dir.canonicalize()?;
    match fails(Step::SyncFolder, &dir) {
        true => Err(injected(Step::SyncFolder)),
        false => Ok(()),
    }
}

pub(super) fn before_write(file: &mut File, bytes: &[u8]) -> io::Result<()> {
    let failed = before(Step::Write, file);
    if failed.is_err() {
        file.write_all(&bytes[..bytes.len() / 2])?;
    }
    failed
}
