//! The control plane's ownership lock at a child process between fork and
//! exec. Such a child has every file of its parent open, and a lock on a
//! file stays in force while anyone has that open file, unless its owner
//! releases it by name. The plane does, so the next owner can open it while
//! the child still has the lock file.
//!
//! A child spends some tens of microseconds there. Two pipes hold it there
//! instead: from a pre-exec hook, after the fork and before the exec, it
//! announces itself and waits. The holder drops its plane on the
//! announcement, opens it again, and only then lets the child go on. The
//! children are spawned with no guard (`pipestream_search::test_support`),
//! as a program that embeds the engine spawns them.
use std::io::{Read, Write};
use std::os::fd::FromRawFd;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use pipestream_search::control_plane::{ControlPolicy, DurableControlPlane};

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "fork-window-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn state(&self) -> PathBuf {
        self.0.join("legacy.json")
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

fn wait_for(counter: &AtomicU64, value: u64) {
    while counter.load(Ordering::Acquire) < value {
        std::hint::spin_loop();
    }
}

/// A close-on-exec pipe, as raw descriptors: a child uses one end from a
/// pre-exec hook, after the fork and before the exec.
fn pipe() -> (i32, i32) {
    let mut ends = [0i32; 2];
    // SAFETY: `pipe2` writes two descriptors into the array it is given.
    let made = unsafe { libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC) };
    assert_eq!(made, 0, "pipe: {}", std::io::Error::last_os_error());
    (ends[0], ends[1])
}

/// One byte over a pipe, raw: for the hook in the child, which makes
/// system calls only.
fn write_byte(descriptor: i32) -> std::io::Result<()> {
    let byte = [1u8];
    // SAFETY: a write of one byte from a stack buffer to a descriptor this
    // process owns.
    if unsafe { libc::write(descriptor, byte.as_ptr().cast(), 1) } == 1 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn read_byte(descriptor: i32) -> std::io::Result<()> {
    let mut byte = [0u8];
    // SAFETY: a read of one byte into a stack buffer from a descriptor this
    // process owns.
    if unsafe { libc::read(descriptor, byte.as_mut_ptr().cast(), 1) } == 1 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Round after round: the holder opens the control plane; the spawner, told
/// the lock is held, spawns a child, which announces itself between fork
/// and exec and waits; the holder, on the announcement, drops the plane,
/// opens it again at once and releases the child.
#[test]
fn a_control_lock_dropped_while_a_child_is_between_fork_and_exec_is_free() {
    const ROUNDS: u64 = 200;
    let dir = Directory::new();
    drop(DurableControlPlane::open(dir.state(), ControlPolicy::default()).unwrap());
    let (announced, announce) = pipe();
    let (released, release) = pipe();
    // SAFETY: each descriptor is owned by this process and handed over once.
    let mut announcements = unsafe { std::fs::File::from_raw_fd(announced) };
    let mut releases = unsafe { std::fs::File::from_raw_fd(release) };
    // Round numbers, each advanced by one side when its step is done.
    let held = Arc::new(AtomicU64::new(0));
    let spawned = Arc::new(AtomicU64::new(0));
    let spawner = {
        let held = Arc::clone(&held);
        let spawned = Arc::clone(&spawned);
        std::thread::spawn(move || {
            for round in 1..=ROUNDS {
                wait_for(&held, round);
                let mut command = Command::new("/bin/true");
                // SAFETY: raw system calls on pipes and no allocation, which
                // a forked child of a multithreaded process may do before
                // exec.
                unsafe {
                    command.pre_exec(move || {
                        write_byte(announce)?;
                        read_byte(released)
                    });
                }
                let status = command.status().unwrap();
                assert!(status.success());
                spawned.store(round, Ordering::Release);
            }
        })
    };
    let mut byte = [0u8; 1];
    for round in 1..=ROUNDS {
        let plane = DurableControlPlane::open_existing(dir.state(), ControlPolicy::default())
            .unwrap_or_else(|e| panic!("round {round}: open rejected: {e}"));
        held.store(round, Ordering::Release);
        announcements.read_exact(&mut byte).unwrap();
        drop(plane);
        let again = DurableControlPlane::open_existing(dir.state(), ControlPolicy::default());
        releases.write_all(&[1]).unwrap();
        wait_for(&spawned, round);
        again.unwrap_or_else(|e| panic!("round {round}: reopen rejected: {e}"));
    }
    spawner.join().unwrap();
    // SAFETY: the raw ends are closed once, here, after the last child.
    unsafe {
        libc::close(announce);
        libc::close(released);
    }
}
