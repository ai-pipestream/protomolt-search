//! Steps of a log that a test lets fail.

use std::fs::File;
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Open,
    /// Half of the bytes get there.
    Write,
    Cut,
    Sync,
}

struct Fault {
    below: PathBuf,
    step: Step,
    /// How many of these steps go through before the first that fails.
    after: usize,
    times: usize,
}

static FAULTS: Mutex<Vec<Fault>> = Mutex::new(Vec::new());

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

/// Let every step below `dir` go through again. Returns whether one had still to fail.
pub(crate) fn clear(dir: &Path) -> bool {
    let below = dir.canonicalize().expect("the folder is there");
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

pub(super) fn before_write(file: &mut File, bytes: &[u8]) -> io::Result<()> {
    let failed = before(Step::Write, file);
    if failed.is_err() {
        file.write_all(&bytes[..bytes.len() / 2])?;
    }
    failed
}
