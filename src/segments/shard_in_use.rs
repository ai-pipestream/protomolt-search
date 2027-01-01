//! Whether another process on this host has a file of a shard open.
//!
//! A node takes no lock on its shard, so an offline tool looks at what the
//! other processes hold instead: every open file and every mapping that is
//! one of the shard's files, by device and inode, so a link, a `..` or a
//! container's other path to the same file is seen as well. A node on
//! another host that uses the same disk is not seen.

use std::collections::BTreeSet;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// The files of a shard: their device and inode, and their inodes alone
/// with their resolved paths, for mappings, whose device column differs
/// from `stat`'s on btrfs and overlayfs.
struct ShardFiles {
    ids: BTreeSet<(u64, u64)>,
    inodes: BTreeSet<u64>,
    paths: BTreeSet<PathBuf>,
}

/// What the look at the host's processes found nothing against: the
/// processes it could not look into, none of which runs like a node.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Unseen(pub Vec<String>);

/// Refuse when a process under `proc_root` (the host's `/proc`) has a file
/// of the shard at `index_path` open or mapped, or when one that runs like a
/// node, or is starting, can't be looked into. A process that has ended
/// holds nothing.
pub(crate) fn refuse_if_in_use(proc_root: &Path, index_path: &Path) -> Result<Unseen, String> {
    let files = shard_files(index_path)?;
    let processes = std::fs::read_dir(proc_root).map_err(|e| {
        format!(
            "cannot list the processes in {} ({e}), so a node that holds the shard would not \
             be seen; run this on Linux",
            proc_root.display()
        )
    })?;
    let me = std::process::id().to_string();
    let (mut hidden, mut unseen) = (Vec::new(), Unseen::default());
    for entry in processes.flatten() {
        let pid = entry.file_name().to_string_lossy().into_owned();
        if pid == me || !pid.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let dir = entry.path();
        let Some(command) = live_command(&dir) else {
            continue;
        };
        match holds(&dir, &files) {
            Ok(false) => {}
            Ok(true) => {
                return Err(format!(
                    "process {pid} ({}) has a file of the shard at {} open; stop it first",
                    short_name(&dir, &command),
                    index_path.display()
                ))
            }
            // One in the middle of its start may become a node.
            Err(error) if command.is_empty() => {
                hidden.push(format!("{pid} ({}): {error}", short_name(&dir, &command)))
            }
            Err(error) if runs_like_a_node(&command, index_path, &files) => {
                hidden.push(format!("{pid} ({}): {error}", command.join(" ")))
            }
            Err(_) => unseen
                .0
                .push(format!("{pid} ({})", short_name(&dir, &command))),
        }
    }
    if !hidden.is_empty() {
        return Err(format!(
            "these processes run like a node and their files can't be looked into, so one of \
             them may hold the shard at {}; stop them, or run this as root: {}",
            index_path.display(),
            hidden.join("; ")
        ));
    }
    Ok(unseen)
}

/// The device and inode of every file under the shard's index path: the
/// path itself and everything beside it named `<file name>.<…>`, followed
/// through links.
fn shard_files(index_path: &Path) -> Result<ShardFiles, String> {
    let name = index_path
        .file_name()
        .ok_or_else(|| format!("{} names no file", index_path.display()))?
        .to_string_lossy()
        .into_owned();
    let parent = index_path.parent().filter(|p| !p.as_os_str().is_empty());
    let parent = parent.unwrap_or(Path::new("."));
    let listed =
        std::fs::read_dir(parent).map_err(|e| format!("list {}: {e}", parent.display()))?;
    let mut files = ShardFiles {
        ids: BTreeSet::new(),
        inodes: BTreeSet::new(),
        paths: BTreeSet::new(),
    };
    let dotted = format!("{name}.");
    for entry in listed {
        let entry = entry.map_err(|e| format!("list {}: {e}", parent.display()))?;
        let entry_name = entry.file_name().to_string_lossy().into_owned();
        if entry_name == name || entry_name.starts_with(&dotted) {
            collect(&entry.path(), &mut files)?;
        }
    }
    Ok(files)
}

fn collect(path: &Path, files: &mut ShardFiles) -> Result<(), String> {
    let meta = std::fs::metadata(path).map_err(|e| format!("stat {}: {e}", path.display()))?;
    files.ids.insert((meta.dev(), meta.ino()));
    files.inodes.insert(meta.ino());
    if let Ok(real) = std::fs::canonicalize(path) {
        files.paths.insert(real);
    }
    if meta.is_dir() {
        let listed =
            std::fs::read_dir(path).map_err(|e| format!("list {}: {e}", path.display()))?;
        for entry in listed {
            let entry = entry.map_err(|e| format!("list {}: {e}", path.display()))?;
            collect(&entry.path(), files)?;
        }
    }
    Ok(())
}

/// The kernel's flag of a kernel thread in `stat`.
const KERNEL_THREAD: u64 = 0x0020_0000;

/// The command line of a process that has not ended; `None` for one that
/// has (a zombie, or one gone since the listing) and for a kernel thread,
/// which holds no file. A process in the middle of its start shows an empty
/// command line for a moment, and is looked into all the same.
fn live_command(proc_dir: &Path) -> Option<Vec<String>> {
    let stat = std::fs::read_to_string(proc_dir.join("stat")).ok()?;
    // `pid (name) state ppid pgrp session tty tpgid flags …`; the name may
    // hold spaces and parentheses, so the fields are counted after its end.
    let mut fields = stat[stat.rfind(')')? + 1..].split_whitespace();
    if matches!(fields.next()?.chars().next(), Some('Z' | 'X')) {
        return None;
    }
    let flags = fields.nth(5)?.parse::<u64>().ok()?;
    if flags & KERNEL_THREAD != 0 {
        return None;
    }
    let raw = std::fs::read(proc_dir.join("cmdline")).ok()?;
    let command = raw.split(|byte| *byte == 0).filter(|part| !part.is_empty());
    Some(
        command
            .map(|part| String::from_utf8_lossy(part).into_owned())
            .collect(),
    )
}

/// Whether a process run as `command` may be a node that holds the shard at
/// `index_path`, which is `files`: our program under its own name, or any
/// program (renamed, or started through a wrapper) with the role of a node,
/// the shard as its index, or a data directory. One with a role that no node
/// takes (a worker with `--role text`) is not, nor is one whose index is
/// something else. Any data directory counts, since a link or a mount can
/// lead from it to the shard where this process doesn't see it.
fn runs_like_a_node(command: &[String], index_path: &Path, files: &ShardFiles) -> bool {
    let program = command.first().map(Path::new).and_then(Path::file_name);
    let program = program.map(|name| name.to_string_lossy());
    if program.is_some_and(|name| name.starts_with("pipestream-search")) {
        return true;
    }
    let args = command.get(1..).unwrap_or_default();
    let mut roles = flag_values(args).filter(|(flag, _)| *flag == "--role");
    if let Some((_, first)) = roles.next() {
        let is_node = |role: &str| matches!(role, "node" | "both");
        return is_node(first) || roles.any(|(_, role)| is_node(role));
    }
    flag_values(args).any(|(flag, value)| match flag {
        "--index" => files.are_of(Path::new(value), index_path),
        "--data-dir" => true,
        _ => false,
    })
}

impl ShardFiles {
    /// Whether these are the files of a node's index `value`: by its name, the
    /// one given here or the one the files really have, as a container may
    /// mount them elsewhere, or by where its links lead.
    fn are_of(&self, value: &Path, index_path: &Path) -> bool {
        let Some(name) = value.file_name() else {
            return false;
        };
        let mut segments = name.to_os_string();
        segments.push(".segments");
        let is_here =
            |path: &Path| std::fs::canonicalize(path).is_ok_and(|real| self.paths.contains(&real));
        index_path.file_name() == Some(name)
            || is_here(value)
            || is_here(&value.with_file_name(&segments))
            || self
                .paths
                .iter()
                .filter_map(|path| path.file_name())
                .any(|real| real == name || real == segments)
    }
}

/// Each `--flag=value`, and each `--flag value` whose value is no flag.
fn flag_values(args: &[String]) -> impl Iterator<Item = (&str, &str)> {
    args.iter().enumerate().filter_map(|(at, arg)| {
        if !arg.starts_with("--") {
            return None;
        }
        if let Some((flag, value)) = arg.split_once('=') {
            return Some((flag, value));
        }
        let value = args.get(at + 1).filter(|next| !next.starts_with("--"))?;
        Some((arg.as_str(), value.as_str()))
    })
}

/// Whether the process has one of `files` open or mapped.
fn holds(proc_dir: &Path, files: &ShardFiles) -> std::io::Result<bool> {
    for fd in std::fs::read_dir(proc_dir.join("fd"))? {
        let meta = match std::fs::metadata(fd?.path()) {
            Ok(meta) => meta,
            // Closed between the listing and the look.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if files.ids.contains(&(meta.dev(), meta.ino())) {
            return Ok(true);
        }
    }
    let maps = std::fs::read_to_string(proc_dir.join("maps"))?;
    Ok(maps.lines().any(|line| maps_a_file(proc_dir, line, files)))
}

/// One line of `maps`: `address perms offset dev inode path`. The inode
/// narrows it down; the mapped path, seen from the process's own root, or
/// as written when that can't be looked at, decides.
fn maps_a_file(proc_dir: &Path, line: &str, files: &ShardFiles) -> bool {
    let inode = line.split_whitespace().nth(4);
    let inode = inode.and_then(|inode| inode.parse::<u64>().ok());
    if !inode.is_some_and(|inode| inode != 0 && files.inodes.contains(&inode)) {
        return false;
    }
    let Some(path) = line.find('/').map(|at| Path::new(&line[at..])) else {
        return false;
    };
    let seen = proc_dir
        .join("root")
        .join(path.strip_prefix("/").unwrap_or(path));
    match std::fs::metadata(&seen) {
        Ok(meta) => files.ids.contains(&(meta.dev(), meta.ino())),
        Err(_) => files.paths.contains(path),
    }
}

fn short_name(proc_dir: &Path, command: &[String]) -> String {
    std::fs::read_to_string(proc_dir.join("comm"))
        .map(|name| name.trim().to_string())
        .ok()
        .or_else(|| command.first().cloned())
        .unwrap_or_else(|| "unknown".to_string())
}
