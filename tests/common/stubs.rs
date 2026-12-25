//! Running a repository script against stub commands: scripts written to a
//! directory that comes first on its PATH, and git kept from every
//! configuration but the test's own.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Mutex, MutexGuard};

/// Runs `command` in `root`, with `root/home` as its home and `root/tmp` for
/// its scratch files. git sees no configuration but its own, and ignores any
/// repository an outer git pointed at.
pub fn isolate(command: &mut Command, root: &Path) {
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_CONFIG_COUNT",
    ] {
        command.env_remove(var);
    }
    command
        .current_dir(root)
        .env("HOME", root.join("home"))
        .env("XDG_CONFIG_HOME", root.join("home"))
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("TMPDIR", root.join("tmp"))
        .env("GIT_AUTHOR_NAME", "Script Test")
        .env("GIT_AUTHOR_EMAIL", "script-test@example.invalid")
        .env("GIT_COMMITTER_NAME", "Script Test")
        .env("GIT_COMMITTER_EMAIL", "script-test@example.invalid")
        .stdin(Stdio::null());
}

/// Held while a stub is written and while this process starts a child.
/// A child started in between would hold the stub's write descriptor until
/// its own exec, and the kernel refuses to run a file open for writing.
fn no_stub_open_for_writing() -> MutexGuard<'static, ()> {
    static GATE: Mutex<()> = Mutex::new(());
    GATE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub fn write_script(path: &Path, body: &str) {
    let _exclusive = no_stub_open_for_writing();
    fs::write(path, format!("#!/usr/bin/env bash\n{body}\n")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

pub fn spawn_output(command: &mut Command) -> Output {
    let child = {
        let _exclusive = no_stub_open_for_writing();
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    child.wait_with_output().unwrap()
}

/// An executable from this process's PATH, by absolute path.
pub fn on_path(name: &str) -> PathBuf {
    let path = std::env::var_os("PATH").expect("PATH");
    std::env::split_paths(&path)
        .map(|dir| dir.join(name))
        .find(|candidate| candidate.is_file())
        .unwrap_or_else(|| panic!("a {name} executable on PATH"))
}
