//! Opening the shards that are placed under the data directory: at a start, and
//! again later where the cause that kept one closed can have passed. A cause
//! that concerns one shard closes that one by name, and the others open.

use std::path::Path;

use super::closed::ClosedShard;
use super::files::{create_dir_durably, is_absent, names_in, remove_dir};
use super::split::end_split;
use super::state::{REMOVED_DIR, SHARDS_DIR};
use super::{NodeAgent, PlacedShard};

impl NodeAgent {
    /// Open and serve every shard placed here before, each where it was.
    /// Returns those that opened; [`Self::closed_shards`] has the others. Fails
    /// only on what concerns them all ([`Self::placed_names`]).
    pub async fn open_placed(&self) -> Result<Vec<String>, String> {
        let names = self.placed_names()?;
        Ok(self.open_each(names).await)
    }

    /// The names under this agent's shards directory. Fails on what concerns
    /// every shard: the layout that collections shared, or a directory that
    /// cannot be created or read.
    pub(super) fn placed_names(&self) -> Result<Vec<String>, String> {
        super::layout::check_data_dir_layout(&self.inner.config.data_dir)?;
        let shards = self.root()?.join(SHARDS_DIR);
        create_dir_durably(&shards)?;
        let mut names = names_in(&shards)?;
        names.sort();
        Ok(names)
    }

    /// End the removals that the node stopped in, and open the shards.
    pub(super) async fn open_each(&self, shard_ids: Vec<String>) -> Vec<String> {
        if let Err(error) = self.end_removals() {
            eprintln!("node {:?}: {error}", self.inner.config.node_id);
        }
        let mut opened = Vec::new();
        for shard_id in shard_ids {
            if self.open_or_close(&shard_id).await {
                opened.push(shard_id);
            }
        }
        opened
    }

    /// Try the closed shards again whose cause can have passed, and have the
    /// plane told of each that opens.
    pub(super) async fn reopen_closed(&self) {
        for (shard_id, closed) in self.closed_shards() {
            if self.shard_dir(&shard_id).is_ok_and(|dir| is_absent(&dir)) {
                self.forget_closed(&shard_id);
            } else if closed.is_retried && self.open_or_close(&shard_id).await {
                self.inner.flush_notify.notify_one();
            }
        }
    }

    /// Whether the shard is served now. If it is not, the reason is kept.
    async fn open_or_close(&self, shard_id: &str) -> bool {
        match self.open_dir(shard_id).await {
            Ok(is_open) => {
                self.forget_closed(shard_id);
                is_open
            }
            Err(closed) => {
                self.close_shard(shard_id, closed);
                false
            }
        }
    }

    /// Serve the shard in the directory of that name. `false` when there is no
    /// record in it: a placement stopped before it wrote one, and goes on when
    /// the plan still wants it.
    async fn open_dir(&self, shard_id: &str) -> Result<bool, ClosedShard> {
        let dir = self.shard_dir(shard_id)?;
        match self.record_of(shard_id, &dir) {
            Ok(Some(placed)) => self.serve(placed).await.map(|_| true),
            Ok(None) => {
                eprintln!(
                    "{}: no placed record (a placement that stopped before writing it); not opened",
                    dir.display()
                );
                Ok(false)
            }
            Err(reason) => Err(ClosedShard::for_now(reason)),
        }
    }

    /// The record in `dir`, if there is one. Fails if it is of another shard,
    /// or if the entry is not a directory that can be read, such as a link to a
    /// disk that is not mounted.
    fn record_of(&self, shard_id: &str, dir: &Path) -> Result<Option<PlacedShard>, String> {
        let entry = std::fs::metadata(dir)
            .map_err(|e| format!("placed shard entry {} cannot be read: {e}", dir.display()))?;
        if !entry.is_dir() {
            return Err(format!(
                "placed shard entry {} is not a directory; only shard directories belong there",
                dir.display()
            ));
        }
        let Some(placed) = PlacedShard::load(dir)? else {
            return Ok(None);
        };
        let record = PlacedShard::path(dir);
        if placed.shard_id != shard_id {
            return Err(format!(
                "{} names shard {:?}, but the directory is that of shard {shard_id:?}",
                record.display(),
                placed.shard_id
            ));
        }
        let config = &self.inner.config;
        if placed.collection != config.collection {
            return Err(format!(
                "{} names collection {:?}, but it is under the root of collection {:?}; move it \
                 under {}",
                record.display(),
                placed.collection,
                config.collection,
                super::collection_root(&config.data_dir, &placed.collection)?
                    .join(SHARDS_DIR)
                    .display()
            ));
        }
        Ok(Some(placed))
    }

    /// Delete what removals have left. A node can stop before it has written
    /// down that it removed such a shard, and that its split and move are over.
    fn end_removals(&self) -> Result<(), String> {
        let rest = self.root()?.join(REMOVED_DIR);
        let ended = names_in(&rest)?.into_iter().map(|id| self.end_removal(&id));
        let failed: Vec<String> = ended.filter_map(Result::err).collect();
        match failed.is_empty() {
            true => remove_dir(&rest),
            false => Err(failed.join("; ")),
        }
    }

    fn end_removal(&self, shard_id: &str) -> Result<(), String> {
        // A later shard can have the name, and a split of its own.
        if !is_absent(&self.shard_dir(shard_id)?) {
            return Ok(());
        }
        self.record_removal(shard_id)?;
        self.forget_move(shard_id)?;
        let config = &self.inner.config;
        end_split(&config.data_dir, &config.collection, shard_id, |_| true)
    }
}
