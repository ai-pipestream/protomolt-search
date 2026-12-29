//! A shard's state as its service, its scans and its writers hold it, and how
//! to wait until the last of them has let go.

use crate::node::*;

/// The state of a shard behind its lock. A call that was ended goes on in its
/// blocking part, which can write to the shard's files until it lets go of this.
pub(crate) struct SharedShard {
    state: RwLock<ShardState>,
    /// Closed once `state` is dropped, with the files it had open.
    #[cfg(feature = "net")]
    held: tokio::sync::watch::Sender<()>,
}

impl SharedShard {
    pub(crate) fn new(state: ShardState) -> Self {
        Self {
            state: RwLock::new(state),
            #[cfg(feature = "net")]
            held: tokio::sync::watch::Sender::default(),
        }
    }

    pub(crate) fn into_state(self) -> ShardState {
        self.state
            .into_inner()
            .expect("nobody panicked under the lock")
    }

    /// Ends once nothing holds this shard any more. Whoever waits for it must
    /// have let go of it as well.
    #[cfg(feature = "net")]
    pub(crate) fn released(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut held = self.held.subscribe();
        async move {
            // Nothing is ever sent, so a change is the end.
            let _ = held.changed().await;
        }
    }
}

impl std::ops::Deref for SharedShard {
    type Target = RwLock<ShardState>;

    fn deref(&self) -> &Self::Target {
        &self.state
    }
}
