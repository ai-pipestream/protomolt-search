//! How many files a process may hold open, and how many its shards need.
//!
//! A shell, a service manager or a container usually starts a process with
//! a soft limit of 1,024 open files and a hard limit far above it. The soft
//! limit is there for programs that would break beyond it; this one doesn't,
//! and a node with some fifteen shards at rest is already there. So a
//! serving process raises its own at the start.

/// The files that `shards` logs hold open at most: each of a log's buckets
/// and its two files beside them, twice while a flush makes them durable,
/// and as much again while a compaction writes the log that follows.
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

/// Raise the soft open-files limit to the hard limit.
#[cfg(feature = "net")]
pub fn raise_limit() -> std::io::Result<Raised> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit/setrlimit read and write a plain struct this
    // function owns; no memory is shared past the calls.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let from = limit.rlim_cur;
    if limit.rlim_cur < limit.rlim_max {
        limit.rlim_cur = limit.rlim_max;
        // SAFETY: as above.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    // rlim_t is u64 on the fleet's targets and other widths elsewhere.
    #[allow(clippy::unnecessary_cast)]
    Ok(Raised {
        from: from as u64,
        to: limit.rlim_cur as u64,
    })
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
