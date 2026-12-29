//! `scripts/rustc-slot.sh` lets only so many rustc processes run at once
//! among all builds that share a slot directory. A stand-in for rustc says
//! when it runs and goes on until it is told to end.
#![cfg(target_os = "linux")]

#[path = "common/scratch.rs"]
mod scratch;

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use scratch::{scratch_path, ScratchPath};

const WRAPPER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/rustc-slot.sh");

/// Whether the wrapper with this process id waits for a slot, which it does
/// by starting `sleep`.
fn waits(wrapper: u32) -> bool {
    let children = std::fs::read_to_string(format!("/proc/{wrapper}/task/{wrapper}/children"));
    children.unwrap().split_whitespace().any(|child| {
        std::fs::read_to_string(format!("/proc/{child}/comm"))
            .is_ok_and(|name| name.trim_end() == "sleep")
    })
}

/// A compile that asked for one of `slots`.
struct Compile(Child);

impl Compile {
    fn ask(dir: &Path, slots: usize) -> Self {
        Self(
            Command::new(WRAPPER)
                .args(["sh", "-c", "exec cat"])
                .env("PIPESTREAM_RUSTC_SLOT_DIR", dir)
                .env("PIPESTREAM_RUSTC_SLOTS", slots.to_string())
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()
                .expect("the wrapper starts"),
        )
    }

    /// Waits until it either runs or is seen waiting for a slot, and tells
    /// which. The wrapper becomes the compile it runs.
    fn runs(&self) -> bool {
        loop {
            let name = std::fs::read_to_string(format!("/proc/{}/comm", self.0.id()));
            if name.unwrap().trim_end() == "cat" {
                return true;
            }
            if waits(self.0.id()) {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Waits until it runs.
    fn until_it_runs(&self) {
        while !self.runs() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn end(mut self) {
        drop(self.0.stdin.take());
        assert!(self.0.wait().unwrap().success());
    }
}

impl Drop for Compile {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn slots(name: &str) -> ScratchPath {
    scratch_path(&format!("rustc-slot-{name}-{}", std::process::id()))
}

#[test]
fn one_more_than_the_slots_waits_until_one_ends() {
    let dir = slots("cap");
    let first = Compile::ask(&dir, 2);
    let second = Compile::ask(&dir, 2);
    assert!(first.runs() && second.runs());

    let third = Compile::ask(&dir, 2);
    assert!(!third.runs());
    first.end();
    third.until_it_runs();
}

#[test]
fn a_killed_compile_frees_its_slot() {
    let dir = slots("killed");
    let killed = Compile::ask(&dir, 1);
    assert!(killed.runs());
    let waiting = Compile::ask(&dir, 1);
    assert!(!waiting.runs());

    drop(killed);
    waiting.until_it_runs();
}

/// Builds on a host ask for fewer slots than a CI job there. However many of
/// them wait, the CI job's compiles never do, whichever came first.
#[test]
fn builds_that_ask_for_fewer_slots_leave_the_rest_to_ci() {
    let dir = slots("ci");
    let (host, ci) = (2, 4);
    let first_ci = Compile::ask(&dir, ci);
    assert!(first_ci.runs());
    let builds: Vec<Compile> = (0..host).map(|_| Compile::ask(&dir, host)).collect();
    assert!(builds.iter().all(Compile::runs));
    let waiting = Compile::ask(&dir, host);
    assert!(!waiting.runs());

    let second_ci = Compile::ask(&dir, ci);
    assert!(second_ci.runs());
    first_ci.end();
    let third_ci = Compile::ask(&dir, ci);
    assert!(third_ci.runs());
    assert!(!waiting.runs());
}

#[test]
fn a_probe_never_waits() {
    let dir = slots("probe");
    let busy = Compile::ask(&dir, 1);
    assert!(busy.runs());

    let mut probe = Command::new(WRAPPER)
        .args(["true", "-vV"])
        .env("PIPESTREAM_RUSTC_SLOT_DIR", &*dir)
        .env("PIPESTREAM_RUSTC_SLOTS", "1")
        .spawn()
        .unwrap();
    let status = loop {
        if let Some(status) = probe.try_wait().unwrap() {
            break status;
        }
        if waits(probe.id()) {
            probe.kill().unwrap();
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    assert!(status.success());
}

#[test]
fn without_a_slot_directory_the_compile_still_runs() {
    let compile = Compile::ask(Path::new("/proc/no-slots-here"), 1);
    assert!(compile.runs());
    compile.end();
}
