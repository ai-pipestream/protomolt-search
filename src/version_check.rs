//! How long a search waits to hear that a shard it takes no row from still
//! stands at its remembered statistics.
//!
//! Such a shard is not needed for the answer, so one that is silent must not
//! hold the search. A shard that is only slow must not go unnoticed either:
//! its read goes on after the search has given it up, and an answer with
//! another version then drops the remembered statistics, for the next search.

use std::collections::HashSet;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The version check timeout unless the configuration says otherwise. The read
/// does no search work, so a healthy shard answers in a few milliseconds plus
/// the way there and back.
pub const DEFAULT_VERSION_CHECK_TIMEOUT: Duration = Duration::from_millis(250);

/// The shards whose version is still awaited after a search gave it up, by
/// address: at most one read each, however many searches a silent shard sees.
#[derive(Clone, Default)]
pub(crate) struct LateVersions(Arc<Mutex<HashSet<String>>>);

/// The entry of one awaited shard, gone with the read.
struct Awaited {
    late: LateVersions,
    shard: String,
}

impl Drop for Awaited {
    fn drop(&mut self) {
        let mut awaited = self.late.0.lock().expect("late versions poisoned");
        awaited.remove(&self.shard);
    }
}

impl LateVersions {
    /// What `read` says of `shard` within `wait`, or none. A read that is
    /// given up goes on in the background, and `heard` gets its answer. `read`
    /// has to end by itself.
    pub(crate) async fn within<T: Send + 'static>(
        &self,
        shard: &str,
        wait: Duration,
        read: impl Future<Output = T> + Send + 'static,
        heard: impl FnOnce(T) + Send + 'static,
    ) -> Option<T> {
        let mut read = Box::pin(read);
        if let Ok(answer) = tokio::time::timeout(wait, &mut read).await {
            return Some(answer);
        }
        if let Some(awaited) = self.awaiting(shard) {
            tokio::spawn(async move {
                heard(read.await);
                drop(awaited);
            });
        }
        None
    }

    /// The entry for `shard`; none when an earlier read of it still runs.
    fn awaiting(&self, shard: &str) -> Option<Awaited> {
        let mut awaited = self.0.lock().expect("late versions poisoned");
        awaited.insert(shard.to_string()).then(|| Awaited {
            late: self.clone(),
            shard: shard.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    const WAIT: Duration = Duration::from_millis(250);

    async fn after(ms: u64) -> u64 {
        tokio::time::sleep(Duration::from_millis(ms)).await;
        ms
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_given_up_is_still_heard_once_a_shard() {
        let late = LateVersions::default();
        let heard = Arc::new(AtomicU32::new(0));
        let count = || {
            let heard = Arc::clone(&heard);
            move |_| {
                heard.fetch_add(1, Ordering::SeqCst);
            }
        };
        assert_eq!(late.within("a", WAIT, after(200), count()).await, Some(200));
        for _ in 0..3 {
            assert_eq!(late.within("a", WAIT, after(2_000), count()).await, None);
        }
        assert_eq!(late.within("b", WAIT, after(2_000), count()).await, None);
        assert_eq!(heard.load(Ordering::SeqCst), 0);
        after(3_000).await;
        assert_eq!(heard.load(Ordering::SeqCst), 2, "one of a, one of b");
        assert_eq!(late.within("a", WAIT, after(2_000), count()).await, None);
        after(3_000).await;
        assert_eq!(heard.load(Ordering::SeqCst), 3, "a is awaited again");
    }
}
