//! How many files a process may hold open, and how many its shards need.
//!
//! A shell, a service manager or a container usually starts a process with
//! a soft limit of 1,024 open files and a hard limit far above it. The soft
//! limit is there for programs that would break beyond it; this one doesn't,
//! and a node with some fifteen shards at rest is already there. So a
//! serving process raises its own at the start.

/// The files that `shards` logs hold open at most: each of a log's buckets
/// and its two files beside them, twice while a flush makes them durable,
/// and as much again while a compaction writes the log that follows. A copy
/// that reads a log opens its files once more for a moment, which isn't counted.
pub fn needed_by_logs(buckets: impl IntoIterator<Item = u32>) -> u64 {
    buckets
        .into_iter()
        .map(|buckets| 4 * (u64::from(buckets) + 2))
        .sum()
}

/// The process's soft open-files limit, from `/proc/self/limits` on
/// Linux; `None` where that file is absent or unreadable.
pub fn soft_limit() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/self/limits").ok()?;
    let line = text
        .lines()
        .find(|line| line.starts_with("Max open files"))?;
    let mut fields = line["Max open files".len()..].split_whitespace();
    let soft = fields.next()?;
    if soft == "unlimited" {
        return Some(u64::MAX);
    }
    soft.parse().ok()
}

/// The soft limit before and after [`raise_limit`].
#[cfg(feature = "net")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Raised {
    pub from: u64,
    pub to: u64,
}

/// What macOS lets a process hold (`OPEN_MAX`) when its hard limit says "unlimited": it
/// refuses a soft limit above its own.
#[cfg(feature = "net")]
const MOST_WHERE_UNLIMITED_IS_REFUSED: u64 = 10_240;

/// Raise the soft open-files limit to the hard limit, or as far as the system lets it.
#[cfg(feature = "net")]
pub fn raise_limit() -> std::io::Result<Raised> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes a plain struct this function owns; no memory is
    // shared past the call.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let hard = limit.rlim_max;
    // rlim_t is u64 on the fleet's targets and other widths elsewhere.
    #[allow(clippy::unnecessary_cast)]
    raise_from(limit.rlim_cur as u64, hard as u64, |soft| {
        limit.rlim_cur = soft as libc::rlim_t;
        // SAFETY: setrlimit reads a plain struct this function owns.
        match unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } {
            0 => Ok(()),
            _ => Err(std::io::Error::last_os_error()),
        }
    })
}

/// [`raise_limit`] for a process whose limits are `from` and `hard`, and whose system takes
/// or refuses a soft limit by `set`.
#[cfg(feature = "net")]
fn raise_from(
    from: u64,
    hard: u64,
    mut set: impl FnMut(u64) -> std::io::Result<()>,
) -> std::io::Result<Raised> {
    let mut to = hard.max(from);
    if to > from {
        if let Err(refused) = set(to) {
            to = MOST_WHERE_UNLIMITED_IS_REFUSED.min(hard);
            if to <= from || set(to).is_err() {
                return Err(refused);
            }
        }
    }
    Ok(Raised { from, to })
}

/// Raise the limit of a serving process and say on standard error what it
/// is, with a warning where that is less than `needed`.
#[cfg(feature = "net")]
pub fn raise_and_report(needed: u64) {
    let limit = match raise_limit() {
        Ok(Raised { from, to }) => {
            eprintln!("open files: this process may hold {to} (it was started with {from})");
            Some(to)
        }
        Err(error) => {
            eprintln!("open files: the limit stays as it is: {error}");
            soft_limit()
        }
    };
    if let Some(limit) = limit.filter(|limit| *limit < needed) {
        eprintln!(
            "WARNING: the logs of the configured shards may hold {needed} files open, more than \
             the {limit} this process may: raise the hard limit (LimitNOFILE= under systemd, \
             --ulimit nofile= for a container), or writes and flushes can fail"
        );
    }
}

#[cfg(all(test, feature = "net"))]
mod tests {
    use super::*;

    /// Raises from 256 to `hard` on a system that takes no more than `most`.
    fn raised(hard: u64, most: u64) -> Option<u64> {
        let set = |soft| match soft <= most {
            true => Ok(()),
            false => Err(std::io::Error::from(std::io::ErrorKind::InvalidInput)),
        };
        raise_from(256, hard, set).ok().map(|raised| raised.to)
    }

    #[test]
    fn a_system_that_refuses_its_hard_limit_gives_what_it_has() {
        assert_eq!(raised(4_096, u64::MAX), Some(4_096));
        assert_eq!(raised(u64::MAX, 10_240), Some(10_240));
        assert_eq!(raised(u64::MAX, 1_000), None);
        assert_eq!(raised(256, 0), Some(256), "nothing to raise");
    }
}
