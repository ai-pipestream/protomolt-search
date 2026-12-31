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

    /// Tells when nothing holds this shard any more. Whoever waits for it must
    /// have let go of it as well.
    #[cfg(feature = "net")]
    pub(crate) fn released(&self) -> Released {
        Released(self.held.subscribe())
    }
}

/// Whether anything holds a shard. It doesn't hold the shard itself.
#[cfg(feature = "net")]
#[derive(Clone)]
pub(crate) struct Released(tokio::sync::watch::Receiver<()>);

#[cfg(feature = "net")]
impl Released {
    pub(crate) fn is_done(&self) -> bool {
        // Nothing is ever sent, so an error is the end.
        self.0.has_changed().is_err()
    }

    pub(crate) async fn done(&mut self) {
        while self.0.changed().await.is_ok() {}
    }
}

impl std::ops::Deref for SharedShard {
    type Target = RwLock<ShardState>;

    fn deref(&self) -> &Self::Target {
        &self.state
    }
}
