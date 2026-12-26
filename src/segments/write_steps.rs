//! A test seam in the writes that change which files a shard has: called on the
//! writing thread after each step that a process can die behind.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

/// What the write has just done.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Made the segment's private directory.
    Made,
    /// Copied the artifacts into it.
    Copied,
    /// Written the segment's record there and synced it.
    Recorded,
    /// Renamed the directory to the segment's id.
    Renamed,
    /// Written the manifest that names the segment, beside the live one.
    ManifestWritten,
    /// Renamed that manifest over the live one.
    ManifestRenamed,
    /// Made another image whole beside the shard, with its log.
    ImageStaged,
    /// Decided for that image, or moved one part of it or of the old one.
    ImageMoved,
}

impl Step {
    /// Those of a segment's write.
    pub(crate) const ALL: [Self; 6] = [
        Self::Made,
        Self::Copied,
        Self::Recorded,
        Self::Renamed,
        Self::ManifestWritten,
        Self::ManifestRenamed,
    ];
}

type Watcher = Box<dyn FnMut(Step)>;

thread_local! {
    static WATCHER: RefCell<Option<Watcher>> = const { RefCell::new(None) };
}

/// Run `write` with `watcher` called after each step on this thread.
pub(crate) fn watched<T>(watcher: impl FnMut(Step) + 'static, write: impl FnOnce() -> T) -> T {
    WATCHER.with(|slot| *slot.borrow_mut() = Some(Box::new(watcher)));
    let result = write();
    WATCHER.with(|slot| *slot.borrow_mut() = None);
    result
}

pub(crate) fn reached(step: Step) {
    WATCHER.with(|slot| {
        if let Some(watcher) = slot.borrow_mut().as_mut() {
            watcher(step);
        }
    });
}

/// Run `write`, copying `directory` beside itself after each step. The
/// copies are what a process that died there leaves, in order.
pub(crate) fn copied_at_each_step<T>(
    directory: &Path,
    write: impl FnOnce() -> T,
) -> (T, Vec<(Step, PathBuf)>) {
    let copies = Rc::new(RefCell::new(Vec::new()));
    let (taken, from) = (Rc::clone(&copies), directory.to_path_buf());
    let result = watched(
        move |step| {
            let mut name = from.clone().into_os_string();
            name.push(format!("-{}-{step:?}", taken.borrow().len()));
            copy_tree(&from, Path::new(&name));
            taken.borrow_mut().push((step, name.into()));
        },
        write,
    );
    (result, copies.take())
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
