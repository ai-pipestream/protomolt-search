//! `scripts/ci-temp-dir.sh` gives each CI job a temp dir of its own and
//! clears away what a killed job left behind, never what a job still uses.
#![cfg(target_os = "linux")]

#[path = "common/scratch.rs"]
mod scratch;

use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use scratch::{scratch_path, ScratchPath};

const SCRIPT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/ci-temp-dir.sh");

/// A job that has asked for its temp dir. Its process group stands in for
/// the container: killing it ends everything the job left running.
struct Job {
    group: u32,
    dir: PathBuf,
}

impl Job {
    fn start(root: &Path) -> Child {
        Self::spawn(Command::new(SCRIPT).arg(root))
    }

    /// Runs `command`, which starts the script, in a process group of its own.
    fn spawn(command: &mut Command) -> Child {
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .expect("the script starts")
    }

    fn started(child: Child) -> Self {
        let group = child.id();
        let output = child.wait_with_output().expect("the script ends");
        let job = Self {
            group,
            dir: PathBuf::from(String::from_utf8_lossy(&output.stdout).trim_end()),
        };
        assert!(output.status.success(), "{output:?}");
        assert!(job.dir.is_dir(), "{output:?}");
        job
    }

    fn new(root: &Path) -> Self {
        Self::started(Self::start(root))
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-KILL", "--", &format!("-{}", self.group)])
            .status();
    }
}

fn root(name: &str) -> ScratchPath {
    scratch_path(&format!("ci-temp-dir-{name}-{}", std::process::id()))
}

/// Whether nobody holds a lock on `path`.
fn is_free(path: &Path) -> bool {
    let taken = Command::new("flock")
        .arg("--nonblock")
        .arg(path)
        .arg("true")
        .status()
        .expect("flock runs");
    taken.success()
}

/// Waits until the kernel has dropped the lock of a killed job.
fn wait_until_released(dir: &Path) {
    let released = Command::new("flock")
        .arg(dir)
        .arg("true")
        .status()
        .expect("flock runs");
    assert!(released.success());
}

#[test]
fn jobs_that_start_together_each_get_an_empty_directory_of_their_own() {
    let root = root("together");
    let starting: Vec<Child> = (0..8).map(|_| Job::start(&root)).collect();
    let jobs: Vec<Job> = starting.into_iter().map(Job::started).collect();

    let mut dirs: Vec<&Path> = jobs.iter().map(|job| job.dir.as_path()).collect();
    dirs.sort_unstable();
    dirs.dedup();
    assert_eq!(dirs.len(), 8);
    for dir in dirs {
        assert_eq!(dir.parent(), Some(&*root));
        assert_eq!(std::fs::read_dir(dir).unwrap().count(), 0);
    }
}

#[test]
fn a_killed_jobs_directory_goes_and_a_running_jobs_stays() {
    let root = root("killed");
    let running = Job::new(&root);
    let killed = Job::new(&root);
    std::fs::write(running.dir.join("kept"), b"kept").unwrap();
    std::fs::create_dir_all(killed.dir.join("deep/er")).unwrap();
    std::fs::write(killed.dir.join("deep/er/left"), b"left").unwrap();
    // Somebody's own directory, linked to among the jobs'.
    let elsewhere = root.join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    std::fs::write(elsewhere.join("kept"), b"kept").unwrap();
    std::os::unix::fs::symlink(&elsewhere, root.join("job.link")).unwrap();

    let while_both_run = Job::new(&root);
    assert!(killed.dir.join("deep/er/left").is_file());

    let left = killed.dir.clone();
    drop(killed);
    wait_until_released(&left);
    let next = Job::new(&root);

    assert!(!left.exists());
    assert_eq!(std::fs::read(elsewhere.join("kept")).unwrap(), b"kept");
    assert_eq!(std::fs::read(running.dir.join("kept")).unwrap(), b"kept");
    assert!(while_both_run.dir.is_dir());
    assert_ne!(next.dir, running.dir);
}

/// A caller that holds locks of its own, as a runner does that lets one build
/// at a time onto its host, has them back as soon as it closes them.
#[test]
fn a_callers_locks_are_free_once_the_script_and_the_caller_are_done() {
    let root = root("caller");
    let locks = scratch_path(&format!("ci-temp-dir-locks-{}", std::process::id()));
    std::fs::create_dir_all(&*locks).unwrap();
    // Numbers below and above the ones bash hands out, and its own highest.
    // What the test inherits is closed first: with a file already open at 3,
    // as under `flock FILE cargo test`, the `exec` below leaves 10 closed.
    let caller = r#"
        for open in /proc/$$/fd/*; do
          open=${open##*/}
          if ((open > 2)); then exec {open}>&-; fi
        done 2>/dev/null
        cd "$2"
        exec 3>three 10>ten 57>fifty-seven 255>highest
        flock 3 && flock 10 && flock 57 && flock 255 && "$0" "$1"
    "#;
    let mut command = Command::new("bash");
    command
        .args(["-c", caller, SCRIPT])
        .arg(&*root)
        .arg(&*locks);
    let job = Job::started(Job::spawn(&mut command));

    for lock in ["three", "ten", "fifty-seven", "highest"] {
        assert!(is_free(&locks.join(lock)), "{lock} is still held");
    }
    assert!(!is_free(&job.dir), "the job's directory is held");
}
