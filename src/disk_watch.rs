//! A test seam before the waits for the disk that put a shard's files in place:
//! called on the thread that is about to wait, with the file or folder that it
//! syncs. What the thread did before is in the files by then, as a process that
//! dies there leaves it.

use std::cell::RefCell;
use std::path::Path;

type Watcher = Box<dyn FnMut(&Path)>;

thread_local! {
    static WATCHER: RefCell<Option<Watcher>> = const { RefCell::new(None) };
}

/// Run `work` with `watcher` called before each such wait on this thread. The
/// waits of the watcher itself are not watched.
pub(crate) fn watched<T>(watcher: impl FnMut(&Path) + 'static, work: impl FnOnce() -> T) -> T {
    struct Over;
    impl Drop for Over {
        fn drop(&mut self) {
            WATCHER.with(|slot| *slot.borrow_mut() = None);
        }
    }
    let _over = Over;
    WATCHER.with(|slot| *slot.borrow_mut() = Some(Box::new(watcher)));
    work()
}

/// `path` is about to be synced.
pub(crate) fn syncing(path: &Path) {
    let Some(mut watcher) = WATCHER.with(|slot| slot.borrow_mut().take()) else {
        return;
    };
    watcher(path);
    WATCHER.with(|slot| *slot.borrow_mut() = Some(watcher));
}
