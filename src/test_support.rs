//! Test-only process hygiene: the exclusive file locks across a spawn, and
//! the children a test runs.
//!
//! `flock` locks belong to an open file description. Between `fork` and
//! `exec`, a child process keeps duplicates of every descriptor of the test
//! process, so a lock the parent lets go by closing its file in that window
//! stays in force until the child's close-on-exec sweep. A test that drops
//! its last handle and reopens the file could then see "would block" only
//! because a sibling test was spawning a worker at that instant.
//!
//! The library's own locks are released by name (`crate::file_lock`, and
//! redb for its files), which frees them whoever else has the file open. The
//! guard below holds for what a test locks and only closes.
//!
//! Two layers close the window, and both are needed:
//!
//! - Workers spawn under the write side of one process-wide guard, and
//!   every lock acquisition takes the read side, so an open does not overlap
//!   a fork.
//! - The child closes its inherited regular-file descriptors before it
//!   execs (`close_files_and_ports_after_fork`). `Command::spawn` returning
//!   does not mean the child has finished its close-on-exec sweep: with
//!   the `clone(CLONE_VFORK)` spawn glibc uses, the kernel resumes the
//!   parent when the child gives up the shared address space, which is
//!   before the sweep. On kernel 7.0 with glibc 2.43 a probe in
//!   the shape of a test (hold, spawn under the guard, drop, re-take
//!   through a fresh open) saw the re-take rejected 6 times in 120,000
//!   rounds, with the parent's file still in the child's table after
//!   `spawn` returned. With the descriptors closed before exec, a `spawn`
//!   that returned means the descriptions are closed, however the parent
//!   was resumed: the fork path std uses when a pre-exec hook is set
//!   reports over a pipe the hook leaves open. The same probe with the
//!   hook: 0 in 160,000.
//!
//! A UDP port is like such a lock: it is taken until the last copy of its
//! socket is closed. So the hook closes the sockets that have a port, too, and
//! a bind of a port that this process had before waits for the guard first.
//! (A TCP listener is ended by name, see `crate::listener`.)
//!
//! Nothing else is closed: the pipes std and tokio hold must survive (std
//! reports an exec failure over one). The hook runs in the child of a multithreaded process, so it makes raw
//! system calls and makes no allocation.
//!
//! The lib test binary gets both layers under `cfg(test)`. An integration
//! test binary links the library without `cfg(test)`, so the `fork-guard`
//! feature compiles the handoff into the lock takes and makes this module
//! public; the crate's dev-dependency on itself turns the feature on for
//! every test build and for no serving binary. A test binary that spawns
//! this same executable (the crash harnesses under `tests/`) spawns through
//! [`ForkGuarded`].
//!
//! `reexecuted_alone` spawns the lib test binary the same way, to run one
//! test in a process of its own. `reexecuted` and `reexecution` are its two
//! halves, for a test whose child is not meant to pass, and
//! `without_core_files` starts a child that is meant to abort.
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::{RwLock, RwLockReadGuard};

static FORK_GUARD: RwLock<()> = RwLock::new(());

/// Held by every lock acquisition while it takes the lock.
pub fn lock_handoff() -> RwLockReadGuard<'static, ()> {
    FORK_GUARD
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// `Command::spawn` / `Command::status` / `Command::output` with the
/// fork-to-exec window under the write guard and the inherited regular
/// files closed before exec.
pub trait ForkGuarded {
    fn spawn_guarded(&mut self) -> std::io::Result<Child>;
    fn status_guarded(&mut self) -> std::io::Result<ExitStatus>;
    fn output_guarded(&mut self) -> std::io::Result<Output>;
}

fn spawn_guarded(command: &mut Command) -> std::io::Result<Child> {
    let _fork = FORK_GUARD
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: the hook makes no allocation and makes raw system calls
        // only, which is what a child of a multithreaded process may do
        // between fork and exec.
        unsafe {
            command.pre_exec(close_files_and_ports_after_fork);
        }
    }
    // The guard covers all of `spawn`: the child's inherited
    // descriptors are closed by the hook before the parent resumes.
    command.spawn()
}

impl ForkGuarded for Command {
    fn spawn_guarded(&mut self) -> std::io::Result<Child> {
        spawn_guarded(self)
    }

    fn status_guarded(&mut self) -> std::io::Result<ExitStatus> {
        spawn_guarded(self)?.wait()
    }

    fn output_guarded(&mut self) -> std::io::Result<Output> {
        self.stdout(Stdio::piped()).stderr(Stdio::piped());
        spawn_guarded(self)?.wait_with_output()
    }
}

/// Runs the named lib test alone in a child process, where no other test
/// moves the process-wide state it reads, and returns true. In that child
/// returns false, so the test body runs. The child is the process that finds
/// its parent's id under `marker`; any other value there is not this
/// helper's, and the test is still run in a child. The child must report
/// exactly one test run: a name that matched nothing would otherwise pass
/// without testing anything.
#[cfg(test)]
pub(crate) fn reexecuted_alone(marker: &str, test: &str, what: &str) -> bool {
    if reexecuted(marker) {
        return false;
    }
    let runner = Command::new(std::env::current_exe().unwrap());
    let output = reexecution(runner, marker, test).output_guarded().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "isolated {what} test failed:\n{}\n{}",
        stdout,
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stdout.contains("1 passed"),
        "isolated {what} test did not run {test}:\n{stdout}"
    );
    true
}

/// Whether this process is the child a [`reexecution`] under `marker`
/// spawns: the one that finds its parent's id there.
#[cfg(test)]
pub(crate) fn reexecuted(marker: &str) -> bool {
    let parent = std::os::unix::process::parent_id().to_string();
    std::env::var(marker).is_ok_and(|spawned_by| spawned_by == parent)
}

/// `runner`, which starts this lib test binary, told to run the named
/// test alone as the child [`reexecuted`] recognizes.
#[cfg(test)]
pub(crate) fn reexecution(mut runner: Command, marker: &str, test: &str) -> Command {
    runner
        .args(["--exact", test, "--nocapture"])
        .env(marker, std::process::id().to_string());
    runner
}

/// Second owners of this process's open files at `path`, as a child between
/// fork and exec is one, or a program that looks at this process's open
/// files. Whatever the process closes, these keep open until they drop.
#[cfg(all(test, target_os = "linux"))]
pub(crate) fn share_open_files(path: &std::path::Path) -> Vec<std::os::fd::OwnedFd> {
    share(&path.canonicalize().unwrap())
}

/// Second owners of the socket that listens on this loopback port.
#[cfg(all(test, target_os = "linux"))]
pub(crate) fn share_listener(port: u16) -> Vec<std::os::fd::OwnedFd> {
    let addr = format!("0100007F:{port:04X}");
    let sockets = std::fs::read_to_string("/proc/self/net/tcp").unwrap();
    let listening = |line: &&str| {
        let mut columns = line.split_whitespace().skip(1);
        columns.next() == Some(&addr) && columns.nth(1) == Some("0A")
    };
    let line = sockets.lines().find(listening).expect("a listener");
    let inode = line.split_whitespace().nth(9).unwrap();
    share(std::path::Path::new(&format!("socket:[{inode}]")))
}

/// Second owners of what `/proc/self/fd` names `target`.
#[cfg(all(test, target_os = "linux"))]
fn share(target: &std::path::Path) -> Vec<std::os::fd::OwnedFd> {
    let shared: Vec<_> = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .flatten()
        .filter(|entry| std::fs::read_link(entry.path()).is_ok_and(|it| it == target))
        .map(|entry| {
            let number = entry.file_name().to_str().unwrap().parse().unwrap();
            // SAFETY: the caller has the file open through this call, so the
            // number names its descriptor.
            unsafe { std::os::fd::BorrowedFd::borrow_raw(number) }
                .try_clone_to_owned()
                .unwrap()
        })
        .collect();
    assert!(!shared.is_empty(), "{} is not open", target.display());
    shared
}

/// `program` started with core files off, for a child that is meant to
/// abort: a host that keeps core files would collect one per run. The
/// shell sets the limit and becomes the program, so the child's id and
/// exit status are the program's own.
pub fn without_core_files(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new("sh");
    command
        .args(["-c", "ulimit -c 0 && exec \"$@\"", "sh"])
        .arg(program);
    command
}

/// Descriptors a child may have: past this the hook rejects (`EMFILE`)
/// instead of leaving one open.
#[cfg(target_os = "linux")]
const MAX_CHILD_DESCRIPTORS: usize = 4096;

/// Close every inherited descriptor from 3 up that is a regular file or a
/// socket that can have a port.
/// Runs in the child between fork and exec: `/proc/self/fd` is read with
/// `getdents64` into a fixed buffer, the names are decimal descriptor
/// numbers parsed by hand, and each of these is closed. Errors are
/// raw `errno` values, since building an error message would allocate.
#[cfg(target_os = "linux")]
fn close_files_and_ports_after_fork() -> std::io::Result<()> {
    use std::io::Error;
    // SAFETY: raw system calls on descriptors this process owns; the
    // buffer is read only within the byte count `getdents64` returned and
    // each record's name is read up to its terminating zero, which the
    // kernel writes within the record.
    unsafe {
        let dir = libc::open(
            c"/proc/self/fd".as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        );
        if dir < 0 {
            return Err(Error::last_os_error());
        }
        let mut descriptors = [0i32; MAX_CHILD_DESCRIPTORS];
        let mut count = 0usize;
        let mut buffer = [0u8; 8192];
        loop {
            let read = libc::syscall(libc::SYS_getdents64, dir, buffer.as_mut_ptr(), buffer.len());
            if read < 0 {
                let error = Error::last_os_error();
                libc::close(dir);
                return Err(error);
            }
            if read == 0 {
                break;
            }
            let mut offset = 0usize;
            while offset < read as usize {
                // struct linux_dirent64: d_ino u64, d_off i64, d_reclen u16,
                // d_type u8, then the zero-terminated name.
                let record = buffer.as_ptr().add(offset);
                let record_length = u16::from_ne_bytes([*record.add(16), *record.add(17)]) as usize;
                if record_length == 0 {
                    libc::close(dir);
                    return Err(Error::from_raw_os_error(libc::EIO));
                }
                let mut name = record.add(19);
                let mut number: i32 = 0;
                let mut digits = 0usize;
                let mut decimal = true;
                while *name != 0 {
                    let byte = *name;
                    if !byte.is_ascii_digit() || digits >= 9 {
                        decimal = false;
                        break;
                    }
                    number = number * 10 + i32::from(byte - b'0');
                    digits += 1;
                    name = name.add(1);
                }
                if decimal && digits > 0 && number >= 3 && number != dir {
                    if count == MAX_CHILD_DESCRIPTORS {
                        libc::close(dir);
                        return Err(Error::from_raw_os_error(libc::EMFILE));
                    }
                    descriptors[count] = number;
                    count += 1;
                }
                offset += record_length;
            }
        }
        libc::close(dir);
        for &descriptor in &descriptors[..count] {
            let mut stat: libc::stat = std::mem::zeroed();
            if libc::fstat(descriptor, &mut stat) != 0 {
                continue;
            }
            let is_held = match stat.st_mode & libc::S_IFMT {
                libc::S_IFREG => true,
                libc::S_IFSOCK => can_have_a_port(descriptor),
                _ => false,
            };
            if is_held {
                libc::close(descriptor);
            }
        }
    }
    Ok(())
}

/// Whether this socket is of the internet families. Makes one system call.
#[cfg(target_os = "linux")]
fn can_have_a_port(descriptor: i32) -> bool {
    let mut family: libc::c_int = 0;
    let mut length = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: the kernel writes at most `length` bytes, the size of `family`.
    let asked = unsafe {
        let family = std::ptr::from_mut(&mut family).cast();
        libc::getsockopt(
            descriptor,
            libc::SOL_SOCKET,
            libc::SO_DOMAIN,
            family,
            &mut length,
        )
    };
    asked == 0 && matches!(family, libc::AF_INET | libc::AF_INET6)
}

#[cfg(test)]
mod tests {
    use super::ForkGuarded;
    use crate::file_lock::ExclusiveLock;
    use std::fs::File;
    use std::io::Write;
    use std::process::Command;

    /// The child sees no inherited regular file: it lists its own
    /// descriptors and prints the regular ones among them, and there are
    /// none, while the parent's file is open across the spawn.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_spawned_child_has_no_inherited_regular_file() {
        let dir = std::env::temp_dir().join(format!(
            "fork-guard-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&dir).unwrap();
        let mut kept = File::create(dir.join("kept")).unwrap();
        kept.write_all(b"kept across the spawn").unwrap();
        let kept = ExclusiveLock::try_acquire(kept).unwrap();
        let output = Command::new("/bin/sh")
            .arg("-c")
            .arg("for f in /proc/self/fd/*; do n=${f##*/}; [ \"$n\" -ge 3 ] && [ -f \"$f\" ] && readlink \"$f\"; done; exit 0")
            .output_guarded()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let listed = String::from_utf8(output.stdout).unwrap();
        assert!(
            listed.trim().is_empty(),
            "the child inherited regular files:\n{listed}"
        );
        // The lock and the file are unchanged in the parent.
        let again = File::create(dir.join("kept")).unwrap();
        assert!(again.try_lock().is_err(), "the parent's lock was lost");
        drop(kept);
        again.try_lock().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A child has none of the sockets with a port, though these here are not
    /// closed on exec, and keeps the others.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_spawned_child_has_no_inherited_port() {
        use std::net::{TcpListener, UdpSocket};
        use std::os::fd::{AsRawFd, OwnedFd};
        use std::os::unix::net::UnixStream;
        let (unix, _other) = UnixStream::pair().unwrap();
        let sockets: [OwnedFd; 3] = [
            TcpListener::bind("127.0.0.1:0").unwrap().into(),
            UdpSocket::bind("127.0.0.1:0").unwrap().into(),
            unix.into(),
        ];
        let names = sockets.each_ref().map(|socket| {
            // SAFETY: the number names a descriptor that this test owns.
            let cleared = unsafe { libc::fcntl(socket.as_raw_fd(), libc::F_SETFD, 0) };
            assert_eq!(cleared, 0);
            std::fs::read_link(format!("/proc/self/fd/{}", socket.as_raw_fd())).unwrap()
        });
        let output = Command::new("/bin/sh")
            // One call for each: the shell's own look at the folder is gone by then,
            // and not every `readlink` goes on after a name that it can't read.
            .args([
                "-c",
                "for f in /proc/$$/fd/*; do readlink \"$f\"; done; exit 0",
            ])
            .output_guarded()
            .unwrap();
        let listed = String::from_utf8(output.stdout).unwrap();
        let is_there = names.map(|name| listed.contains(name.to_str().unwrap()));
        assert_eq!(is_there, [false, false, true], "{listed}");
    }

    /// Hold the lock, drop it and take it again through a fresh open, again
    /// and again, while one thread spawns two hundred children and another
    /// looks at this process's open files, as a process monitor does. Each
    /// has the locked file open for an instant that no guard covers.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_lock_dropped_during_spawns_is_free_at_once() {
        use std::sync::atomic::{AtomicU64, Ordering};
        const SPAWNS: u64 = 200;
        let path = std::env::temp_dir().join(format!(
            "fork-guard-retake-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let spawned = AtomicU64::new(0);
        let running = || spawned.load(Ordering::Relaxed) < SPAWNS;
        let mut rounds = 0u64;
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..SPAWNS {
                    let status = Command::new("/bin/true").status_guarded();
                    spawned.fetch_add(1, Ordering::Relaxed);
                    assert!(status.unwrap().success());
                }
            });
            scope.spawn(|| {
                while running() {
                    for entry in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
                        let _ = std::fs::read_link(entry.path());
                    }
                }
            });
            while running() {
                let lock = ExclusiveLock::try_acquire(File::create(&path).unwrap());
                drop(lock.unwrap_or_else(|e| panic!("round {rounds}: take rejected: {e}")));
                rounds += 1;
            }
        });
        assert!(rounds >= SPAWNS, "{rounds} takes during {SPAWNS} spawns");
        std::fs::remove_file(&path).unwrap();
    }
}
