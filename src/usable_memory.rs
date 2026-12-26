//! How much memory this process may use.

use std::path::{Component, Path, PathBuf};
use std::sync::OnceLock;

/// The machine's memory, or the lowest limit of the control groups this
/// process is in where that is less: a process past such a limit is killed
/// however much the machine has. `None` where the host does not say.
pub(crate) fn usable_memory() -> Option<u64> {
    static USABLE: OnceLock<Option<u64>> = OnceLock::new();
    *USABLE.get_or_init(|| usable_memory_under(Path::new("/")))
}

fn usable_memory_under(root: &Path) -> Option<u64> {
    let read = |path: &str| std::fs::read_to_string(root.join(path)).unwrap_or_default();
    let machine = machine_memory(&read("proc/meminfo"));
    let groups = read("proc/self/cgroup");
    let mounts = read("proc/self/mountinfo");
    let limits = mounts
        .lines()
        .filter_map(GroupMount::parse)
        .filter_map(|mount| mount.lowest_limit(root, &groups));
    machine.into_iter().chain(limits).min()
}

fn machine_memory(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find(|line| line.starts_with("MemTotal:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    kib.checked_mul(1024)
}

/// A mounted tree of control groups that limits memory.
struct GroupMount {
    /// The group whose directory is the mount point. A container without a
    /// namespace for its groups has its own group here.
    top: PathBuf,
    point: PathBuf,
    /// Version 2 has one tree for every resource, version 1 one for memory.
    v2: bool,
}

impl GroupMount {
    /// One line of `/proc/self/mountinfo`, if it mounts such a tree.
    fn parse(line: &str) -> Option<Self> {
        let (mount, filesystem) = line.split_once(" - ")?;
        let mut mount = mount.split(' ').skip(3);
        let (top, point) = (mount.next()?, mount.next()?);
        let mut filesystem = filesystem.split(' ');
        let v2 = match (filesystem.next()?, filesystem.nth(1)) {
            ("cgroup2", _) => true,
            ("cgroup", Some(options)) if options.split(',').any(|o| o == "memory") => false,
            _ => return None,
        };
        Some(Self {
            top: unescape(top).into(),
            point: unescape(point).into(),
            v2,
        })
    }

    /// The lowest limit between the process's group in this tree and the
    /// mount point. A group without a limit still has those above it.
    fn lowest_limit(&self, root: &Path, groups: &str) -> Option<u64> {
        // Lines of `/proc/self/cgroup` are `id:controllers:path`, with no
        // controllers named for version 2.
        let group = groups.lines().find_map(|line| {
            let mut parts = line.splitn(3, ':').skip(1);
            let (controllers, path) = (parts.next()?, parts.next()?);
            let ours = match self.v2 {
                true => controllers.is_empty(),
                false => controllers.split(',').any(|c| c == "memory"),
            };
            ours.then(|| Path::new(path))
        })?;
        // A group outside of the mounted part is not visible from here; the
        // mount point then is the closest group that is.
        let below = group
            .strip_prefix(&self.top)
            .ok()
            .filter(|path| !path.components().any(|part| part == Component::ParentDir))
            .unwrap_or(Path::new(""));
        let point = root.join(self.point.strip_prefix("/").ok()?);
        // Past `memory.high` a process is not killed, but held up on every
        // allocation until it has given memory back.
        let files: &[&str] = match self.v2 {
            true => &["memory.max", "memory.high"],
            false => &["memory.limit_in_bytes"],
        };
        // Version 2 writes `max` where there is no limit, which does not
        // parse; version 1 writes a number past any machine's memory.
        below
            .ancestors()
            .flat_map(|path| files.iter().map(move |file| path.join(file)))
            .filter_map(|file| std::fs::read_to_string(point.join(file)).ok())
            .filter_map(|limit| limit.trim().parse().ok())
            .min()
    }
}

/// Undo the octal escapes `mountinfo` writes for blanks and backslashes.
fn unescape(field: &str) -> String {
    let mut out = String::with_capacity(field.len());
    let mut parts = field.split('\\');
    out.push_str(parts.next().unwrap_or_default());
    for part in parts {
        let code = part.get(..3).and_then(|c| u8::from_str_radix(c, 8).ok());
        match code {
            Some(code) => {
                out.push(char::from(code));
                out.push_str(&part[3..]);
            }
            None => {
                out.push('\\');
                out.push_str(part);
            }
        }
    }
    out
}

#[cfg(test)]
#[path = "usable_memory_tests.rs"]
mod tests;
