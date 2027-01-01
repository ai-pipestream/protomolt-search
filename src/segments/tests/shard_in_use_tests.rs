//! The look at a process table, over one made here: each process a
//! directory with its state, command line, open files and mappings.

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use super::super::shard_in_use::{refuse_if_in_use, Unseen};

struct Host {
    root: PathBuf,
    proc: PathBuf,
    index: PathBuf,
}

impl Drop for Host {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// A shard `s1.tv` with a catalog file, a shard `s10.tv` beside it, and an
/// empty process table.
fn host(name: &str) -> Host {
    let root = std::env::temp_dir().join(format!("protomolt-in-use-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    for shard in ["s1.tv", "s10.tv"] {
        let segments = root.join("disk").join(format!("{shard}.segments"));
        std::fs::create_dir_all(&segments).unwrap();
        std::fs::write(segments.join("segments.json"), shard).unwrap();
    }
    let proc = root.join("proc");
    std::fs::create_dir_all(&proc).unwrap();
    let index = root.join("disk").join("s1.tv");
    Host { root, proc, index }
}

impl Host {
    /// A process `pid` in `state`, run as `command`, with these files open.
    fn process(&self, pid: u32, state: char, command: &[&str], open: &[&Path]) -> PathBuf {
        self.task(pid, (state, 0), command, open)
    }

    /// [`Self::process`], with the kernel's `flags` for it.
    fn task(&self, pid: u32, state: (char, u64), command: &[&str], open: &[&Path]) -> PathBuf {
        let dir = self.proc.join(pid.to_string());
        std::fs::create_dir_all(dir.join("fd")).unwrap();
        let (state, flags) = state;
        // A name with a space and a parenthesis, as a process may give itself.
        let stat = format!("{pid} (a b) c) {state} 1 1 1 0 -1 {flags} 0 0 0 0\n");
        std::fs::write(dir.join("stat"), stat).unwrap();
        std::fs::write(dir.join("cmdline"), command.join("\0")).unwrap();
        std::fs::write(dir.join("comm"), command[0]).unwrap();
        std::fs::write(dir.join("maps"), "").unwrap();
        for (fd, path) in open.iter().enumerate() {
            std::os::unix::fs::symlink(path, dir.join("fd").join(fd.to_string())).unwrap();
        }
        dir
    }

    fn manifest(&self, shard: &str) -> PathBuf {
        self.root
            .join("disk")
            .join(format!("{shard}.segments"))
            .join("segments.json")
    }

    fn look(&self, index: &Path) -> Result<Unseen, String> {
        refuse_if_in_use(&self.proc, index)
    }
}

#[test]
fn a_file_open_over_a_link_is_seen_by_its_inode() {
    let host = host("link");
    let link = host.root.join("link");
    std::os::unix::fs::symlink(host.root.join("disk"), &link).unwrap();
    host.process(41, 'S', &["sleep", "60"], &[&host.manifest("s1.tv")]);
    for index in [
        host.index.clone(),
        link.join("s1.tv"),
        link.join("..").join("disk").join("s1.tv"),
    ] {
        let error = host.look(&index).unwrap_err();
        assert!(
            error.contains("process 41 (sleep)"),
            "{}: {error}",
            index.display()
        );
    }
}

#[test]
fn another_shard_whose_name_begins_the_same_is_not_this_one() {
    let host = host("prefix");
    host.process(
        42,
        'S',
        &["node", "--index=/data/s10.tv"],
        &[&host.manifest("s10.tv")],
    );
    assert_eq!(host.look(&host.index), Ok(Unseen::default()));
}

/// Make the files of the process at `dir` impossible to list.
fn hide(dir: &Path) {
    std::fs::remove_dir_all(dir.join("fd")).unwrap();
    std::fs::write(dir.join("fd"), b"").unwrap();
}

#[test]
fn an_ended_process_holds_nothing() {
    let host = host("ended");
    for (pid, state) in [(43, 'Z'), (44, 'X')] {
        host.process(pid, state, &["node"], &[&host.manifest("s1.tv")]);
    }
    assert_eq!(host.look(&host.index), Ok(Unseen::default()));
}

#[test]
fn a_mapping_is_seen_by_its_inode_and_path() {
    let host = host("maps");
    let manifest = host.manifest("s1.tv");
    let dir = host.process(45, 'S', &["holder"], &[]);
    let inode = std::fs::metadata(&manifest).unwrap().ino();
    // A device column that is not stat's, as btrfs and overlayfs show.
    let line = format!(
        "7f00-7f10 r--s 00000000 00:99 {inode} {}\n",
        manifest.display()
    );
    std::fs::write(dir.join("maps"), line).unwrap();
    let error = host.look(&host.index).unwrap_err();
    assert!(error.contains("process 45 (holder)"), "{error}");
}

/// A process whose files can't be listed: refused when it runs like a node,
/// named in the answer otherwise.
#[test]
fn a_process_that_cannot_be_looked_into() {
    let host = host("hidden");
    hide(&host.process(46, 'S', &["(sd-pam)"], &[]));
    assert_eq!(
        host.look(&host.index),
        Ok(Unseen(vec!["46 ((sd-pam))".into()]))
    );
    hide(&host.process(47, 'S', &["/usr/bin/pipestream-search", "--role=node"], &[]));
    let error = host.look(&host.index).unwrap_err();
    assert!(
        error.contains("47 (/usr/bin/pipestream-search --role=node)"),
        "{error}"
    );
    assert!(error.contains("run this as root"), "{error}");
}

/// A kernel thread holds no file and is passed over; a process in the middle
/// of its start, with no command line yet, is looked into, and refused when
/// that can't be done.
#[test]
fn a_starting_process_is_looked_into_and_a_kernel_thread_is_not() {
    let host = host("starting");
    let manifest = host.manifest("s1.tv");
    let thread = host.task(48, ('S', 0x0020_0000), &["kworker"], &[]);
    hide(&thread);
    std::fs::write(thread.join("cmdline"), b"").unwrap();
    assert_eq!(host.look(&host.index), Ok(Unseen::default()));
    let starting = host.process(49, 'R', &["holder"], &[&manifest]);
    std::fs::write(starting.join("cmdline"), b"").unwrap();
    let error = host.look(&host.index).unwrap_err();
    assert!(error.contains("process 49 (holder)"), "{error}");
    hide(&starting);
    let error = host.look(&host.index).unwrap_err();
    assert!(
        error.contains("49 (holder)") && error.contains("run this as root"),
        "{error}"
    );
}

/// Programs whose files can't be looked into and that take flags of a
/// node's names for their own ends are named, not refused: a worker with a
/// role of its own, a tool with an index of its own. A node that only its name
/// tells, a renamed one, or one started through a wrapper, is still refused:
/// by its role, by the shard as its index, or by any data directory, which can
/// lead to the shard over links that aren't seen here.
#[test]
fn only_what_may_be_a_node_of_this_shard_is_refused() {
    let host = host("flags");
    let others: [&[&str]; 3] = [
        &["grpc_pdfium", "--worker", "3", "--role", "text"],
        &["grpc_pdfium", "--role=text", "--data-dir=/srv/pdf"],
        &["indexer", "--index", "/srv/other/books.idx"],
    ];
    for (pid, command) in (60..).zip(others) {
        hide(&host.process(pid, 'S', command, &[]));
    }
    let unseen = host.look(&host.index).unwrap();
    assert_eq!(unseen.0.len(), 3, "{unseen:?}");
    // The shard here has no file of its own name, as a split's child.
    assert!(!host.index.exists());
    let nodes: [&[&str]; 9] = [
        &["/usr/bin/pipestream-search", "--config=/etc/n.toml"],
        &["/opt/ps/search", "--index=s1.tv"],
        &["/opt/ps/search", "--data-dir", ".."],
        &["search-node", "--role", "node"],
        &["tini", "--", "/opt/ps/search", "--role=both"],
        &["/opt/ps/search", "--index=/mnt/elsewhere/s1.tv"],
        &["/opt/ps/search", "--data-dir", "/mnt/ps"],
        &["/opt/ps/search", "--data-dir=."],
        &["/opt/ps/search", "--role=both", "--index=other.tv"],
    ];
    for (pid, command) in (70..).zip(nodes) {
        let dir = host.process(pid, 'S', command, &[]);
        hide(&dir);
        let error = host.look(&host.index).unwrap_err();
        assert!(error.contains(&format!("{pid} (")), "{error}");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// A node's index can be a link of another name to the shard, or the shard can be
/// given here by such a link, and a container may mount it elsewhere.
#[test]
fn an_index_is_known_by_its_files_under_another_name() {
    let host = host("names");
    let link = host.root.join("now.tv");
    let segments = host.root.join("now.tv.segments");
    std::os::unix::fs::symlink(host.root.join("disk").join("s1.tv.segments"), segments).unwrap();
    let (plain, plain_link) = (host.root.join("plain.tv"), host.root.join("linked.tv"));
    std::fs::write(&plain, "a shard of one file").unwrap();
    std::os::unix::fs::symlink(&plain, &plain_link).unwrap();
    let cases = [
        (&host.index, link.clone(), true),
        (&link, host.index.clone(), true),
        (&link, PathBuf::from("/mnt/s1.tv"), true),
        (&link, PathBuf::from("/mnt/now.tv"), true),
        (&plain, plain_link, true),
        (&link, host.root.join("disk").join("s10.tv"), false),
        (&host.index, host.root.join("disk").join("s10.tv"), false),
    ];
    for (pid, (given, held, is_node)) in (90..).zip(cases) {
        let held = held.display().to_string();
        let dir = host.process(pid, 'S', &["/opt/ps/search", "--index", &held], &[]);
        hide(&dir);
        assert_eq!(host.look(given).is_err(), is_node, "{given:?} {held}");
        std::fs::remove_dir_all(dir).unwrap();
    }
}
