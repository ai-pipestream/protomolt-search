//! Placed shards that go: the node serves them no more, and their files follow
//! once nothing works on them.
//!
//! A call that was ended goes on in its blocking part, a compaction for minutes. Its
//! writes would come after the delete, or into the shard that gets the place next. So
//! the files stay until the last holder of the shard has let go of it. A round of the
//! worker waits a moment for that and leaves the rest to a later one, because the other
//! shards of the node need their rounds, and so does a node that is to stop.

use std::path::PathBuf;
use std::time::Duration;

use crate::node::Released;

use super::files::{create_dir_durably, is_absent, move_to, remove_dir};
use super::state::REMOVED_DIR;
use super::{NodeAgent, ServedShard};

/// How long a round waits for the calls that end by themselves once their connections
/// are closed.
const A_MOMENT: Duration = Duration::from_secs(1);

/// What a shard goes as, which decides what of it is to be ended with its files.
#[derive(Clone, Copy)]
pub(super) enum Goes {
    /// The plane has ordered its removal.
    Dropped,
    /// Its split is over, and the children have its rows.
    SplitSource,
    /// Its split begins anew and builds another one in its place.
    SplitChild,
}

pub(super) struct Leaving {
    goes: Goes,
    released: Released,
}

impl NodeAgent {
    fn leaving(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<String, Leaving>> {
        self.inner.leaving.lock().expect("leaving lock")
    }

    /// Whether the shard is served no more and something still works on its files.
    pub(super) fn is_leaving(&self, shard_id: &str) -> bool {
        self.leaving().contains_key(shard_id)
    }

    /// End `shard`, which was taken out of the served ones and which the caller holds
    /// nowhere else, and remove its files. Returns whether they are gone. If something
    /// still works on them, [`Self::end_leaving`] removes them in a later round.
    pub(super) async fn let_go(&self, shard: ServedShard, goes: Goes) -> Result<bool, String> {
        let shard_id = shard.shard_id.clone();
        let mut released = shard.node.state.released();
        let leaving = Leaving {
            goes,
            released: released.clone(),
        };
        self.leaving().insert(shard_id.clone(), leaving);
        shard.stop().await;
        if tokio::time::timeout(A_MOMENT, released.done())
            .await
            .is_err()
        {
            eprintln!(
                "node {:?}: shard {shard_id:?} is not served any more; its files go once what \
                 still works on them has ended",
                self.inner.config.node_id
            );
            return Ok(false);
        }
        self.end(&shard_id, goes).map(|()| true)
    }

    /// Remove the files of the shards that nothing works on any more.
    pub(super) fn end_leaving(&self) -> Result<(), String> {
        let is_free = |(id, it): (&String, &Leaving)| {
            let is_free = it.released.is_done();
            is_free.then(|| (id.clone(), it.goes))
        };
        let free: Vec<_> = self.leaving().iter().filter_map(is_free).collect();
        let mut failed = Vec::new();
        for (shard_id, goes) in free {
            match self.end(&shard_id, goes) {
                Ok(()) => eprintln!(
                    "node {:?}: the files of shard {shard_id:?} are gone",
                    self.inner.config.node_id
                ),
                Err(error) => failed.push(format!("removal of {shard_id:?}: {error}")),
            }
        }
        match failed.is_empty() {
            true => Ok(()),
            false => Err(failed.join("; ")),
        }
    }

    /// Remove the files of a shard that nothing works on, with the records that end with
    /// it. After a failure it is done again from the start.
    fn end(&self, shard_id: &str, goes: Goes) -> Result<(), String> {
        let removed = self.move_away(shard_id)?;
        match goes {
            Goes::Dropped => {
                self.record_removal(shard_id)?;
                remove_dir(&self.split_dir(shard_id)?)?;
                self.forget_move(shard_id)?;
            }
            Goes::SplitSource => self.end_split_of_source(shard_id)?,
            Goes::SplitChild => self.forget_closed(shard_id),
        }
        self.leaving().remove(shard_id);
        remove_dir(&removed)
    }

    /// Take the directory of a shard out of its place in one step, so that a delete
    /// which stops half way leaves nothing that a start would serve. Returns what is to
    /// delete.
    pub(super) fn move_away(&self, shard_id: &str) -> Result<PathBuf, String> {
        let dir = self.shard_dir(shard_id)?;
        let rest = self.root()?.join(REMOVED_DIR);
        create_dir_durably(&rest)?;
        let removed = rest.join(shard_id);
        if is_absent(&dir) {
            return Ok(removed);
        }
        remove_dir(&removed)?;
        move_to(&dir, &removed)?;
        crate::postings::fsync_parent(&dir)
            .map_err(|e| format!("fsync the place of {}: {e}", dir.display()))?;
        Ok(removed)
    }
}
