//! Where a split's built children are placed on this node.
//!
//! A child is put together under the split's own directory, with its
//! record beside its image, and moves into the data directory in one
//! rename. So whatever lies at a child's place says whose it is, and a
//! split that stopped before it recorded its children as built can tell
//! its own earlier children, which it replaces, from any other shard,
//! which it leaves alone.

use std::io::ErrorKind;
use std::path::Path;

use crate::pb::PlacementAction;
use crate::replication::LiveChild;
use crate::reshard::ChildImage;

use super::super::host::node_health;
use super::super::{NodeAgent, PlacedShard, ServedShard, SplitChild};
use super::Split;

impl NodeAgent {
    /// The record of a child as the split `action` places it.
    fn child_record(&self, child: &SplitChild, action: &PlacementAction) -> PlacedShard {
        PlacedShard {
            shard_id: child.shard_id.clone(),
            collection: self.inner.config.collection.clone(),
            slot_offset: child.slot_offset,
            slot_limit: Some(child.slot_limit),
            hash_lo: child.hash_lo,
            hash_hi: child.hash_hi,
            source_generation: action.target_generation,
            installed: true,
            split_action: action.action_id,
            ..Default::default()
        }
    }

    /// Empty `work` for a build of the split's children, and clear their
    /// places. What an earlier attempt placed goes: its record never named
    /// the clock those children were cut at, so no tail can go on from
    /// them, and no topology has named them. A place that holds anything
    /// else refuses the split before a file is touched.
    pub(super) async fn clear_split_children(
        &self,
        split: &Split<'_>,
        work: &Path,
    ) -> Result<(), String> {
        let mut earlier = Vec::new();
        for child in &split.state.children {
            let record = self.child_record(child, split.action);
            if self.placed_before(&record)? {
                earlier.push(&child.shard_id);
            }
        }
        remove_dir(work)?;
        let replaced = work.join("replaced");
        create_dir(&replaced)?;
        for shard_id in earlier {
            let served = self.shards().remove(shard_id);
            if let Some(shard) = served {
                shard.stop().await;
            }
            // Out of its place in one step: a delete that stops half way
            // would leave a directory without the record that names it.
            move_to(&self.shard_dir(shard_id), &replaced.join(shard_id))?;
        }
        remove_dir(&replaced)
    }

    /// Whether an earlier attempt of this split placed the child `record`
    /// describes. The split does not choose the port, and a record can leave
    /// out which split it is of.
    fn placed_before(&self, record: &PlacedShard) -> Result<bool, String> {
        let shard_id = &record.shard_id;
        let taken = |by: String| {
            format!(
                "split child {shard_id:?} has no place on this node: {by} is not of this split; \
                 move it away and the split goes on"
            )
        };
        let configured = |shard: &ServedShard| shard.placed.is_none();
        if self.shards().get(shard_id).is_some_and(configured) {
            return Err(taken("the configured shard of that name".to_string()));
        }
        let dir = self.shard_dir(shard_id);
        if is_free(&dir)? {
            return Ok(false);
        }
        let held = PlacedShard::load(&dir)?;
        let ours = held.is_some_and(|held| {
            let (port, split_action) = (held.port, held.split_action);
            held == PlacedShard {
                port,
                split_action,
                ..record.clone()
            }
        });
        if !ours {
            return Err(taken(dir.display().to_string()));
        }
        Ok(true)
    }

    /// Give one child's built image its record, move both to the child's
    /// place, and serve it.
    pub(super) async fn place_split_child(
        &self,
        child: &SplitChild,
        image: &ChildImage,
        action: &PlacementAction,
        work: &Path,
    ) -> Result<LiveChild, String> {
        let record = self.child_record(child, action);
        let assembled = work.join("placing").join(&child.shard_id);
        record.write(&assembled)?;
        let target = assembled.join("shard");
        // An empty child carries only its empty provider image, which the
        // node adopts as its tail with the parent's calibration.
        if image.vector_path.exists() {
            move_to(&image.vector_path, &target)?;
        }
        move_to(
            &crate::node::segments_root(&image.vector_path),
            &crate::node::segments_root(&target),
        )?;
        let dir = self.shard_dir(&child.shard_id);
        move_to(&assembled, &dir)?;
        crate::postings::fsync_parent(&dir)
            .map_err(|e| format!("fsync the place of {}: {e}", dir.display()))?;
        let addr = self.serve_placed(record).await?;
        // The image counts the vectors and the documents it holds. The tail
        // goes by the slots of the child, which a row that lacks one takes too.
        let health = node_health(&addr).await?;
        Ok(LiveChild {
            addr,
            replica: None,
            hash_lo: child.hash_lo,
            hash_hi: child.hash_hi,
            slot_offset: child.slot_offset,
            base_vectors: health.num_vectors,
            base_document_slots: health.document_slots,
            applied_vectors: 0,
            applied_documents: 0,
        })
    }
}

/// Whether nothing stands at `dir`, or an empty directory.
fn is_free(dir: &Path) -> Result<bool, String> {
    match std::fs::read_dir(dir) {
        Ok(mut entries) => Ok(entries.next().is_none()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(true),
        Err(error) => Err(format!("read {}: {error}", dir.display())),
    }
}

fn create_dir(dir: &Path) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(|error| format!("create {}: {error}", dir.display()))
}

/// Delete the directory at `dir`, if there is one.
pub(super) fn remove_dir(dir: &Path) -> Result<(), String> {
    match std::fs::remove_dir_all(dir) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            Err(format!("remove {}: {error}", dir.display()))
        }
        _ => Ok(()),
    }
}

/// Rename `from` to `to`; the split builds beside the shard directories,
/// on their filesystem.
fn move_to(from: &Path, to: &Path) -> Result<(), String> {
    std::fs::rename(from, to)
        .map_err(|error| format!("move {} to {}: {error}", from.display(), to.display()))
}
