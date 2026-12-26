//! Copies that the plane counts on and this node has removed.
//!
//! A copy whose files are missing is not taken for gone: its disk can be one
//! that is not mounted, and it can have writes that no other copy has. So the
//! agent keeps a record of each copy it removes, `<root>/removals/<shard_id>`,
//! until the plane knows of it or the shard is placed here again.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crate::pb::{
    ClusterNodeState, ClusterPlan, PlacementActionKind, ShardReplicaRole, ShardReplicaState,
};

use super::files::{create_dir_durably, is_absent, names_in};
use super::state::{check_path_component, collection_root, REMOVALS_DIR, SHARDS_DIR};
use super::NodeAgent;

impl NodeAgent {
    /// Report each copy that this node has removed, and that `plan` still has
    /// as a ready one of it, as not ready, so that another copy takes its
    /// place. The plane can count on a copy again while its node removes it.
    /// The answer names each report that failed.
    ///
    /// `served` is what the node served before it read `plan`: it serves a
    /// copy before the plane has it as ready, and stops only after the plane
    /// listed its removal or took the split of it.
    pub(super) async fn report_gone(&self, served: &[String], plan: &ClusterPlan) -> Vec<String> {
        let node_id = &self.inner.config.node_id;
        let removals = match self.removals() {
            Ok(removals) => removals,
            Err(error) => return vec![error],
        };
        let mut failed = Vec::new();
        for shard_id in removals {
            let is_served = served.contains(&shard_id) || self.served(&shard_id).is_some();
            if is_served || !self.is_removed(&shard_id) {
                continue;
            }
            let mut copies = plan.replicas.iter();
            let copy = copies.find(|it| it.shard_id == shard_id && &it.node_id == node_id);
            let ended = match copy {
                None => self.forget_removal(&shard_id),
                Some(copy) if is_missed(node_id, copy, plan) => self.send_gone(copy).await,
                Some(_) => Ok(()),
            };
            failed.extend(ended.err());
        }
        failed
    }

    async fn send_gone(&self, copy: &ShardReplicaState) -> Result<(), String> {
        eprintln!(
            "node {:?}: shard {:?} was removed here, but the plane has a ready copy of this \
             node at {}; reporting it as not ready",
            copy.node_id, copy.shard_id, copy.addr
        );
        let gone = ShardReplicaState {
            ready: false,
            closed: String::new(),
            // The plane can have made another copy the primary since.
            role: ShardReplicaRole::Replica as i32,
            ..copy.clone()
        };
        self.send_report(gone).await
    }

    /// The shards with the record of a removal.
    fn removals(&self) -> Result<Vec<String>, String> {
        let mut shard_ids = names_in(&self.root()?.join(REMOVALS_DIR))?;
        shard_ids.sort();
        Ok(shard_ids)
    }

    /// Whether the agent has removed the shard, and nothing is in its place.
    pub(super) fn is_removed(&self, shard_id: &str) -> bool {
        self.removal(shard_id).is_ok_and(|record| record.is_file())
            && self.shard_dir(shard_id).is_ok_and(|dir| is_absent(&dir))
    }

    pub(super) fn removal(&self, shard_id: &str) -> Result<PathBuf, String> {
        check_path_component("shard id", shard_id)?;
        Ok(self.root()?.join(REMOVALS_DIR).join(shard_id))
    }

    /// Record that the shard's directory has left its place. Called after that
    /// is durable and before anything of the shard is deleted.
    pub(super) fn record_removal(&self, shard_id: &str) -> Result<(), String> {
        record_removal_in(&self.root()?, shard_id)
    }

    /// The plane knows of the removal, or the shard is placed here again.
    pub(super) fn forget_removal(&self, shard_id: &str) -> Result<(), String> {
        let record = self.removal(shard_id)?;
        let removed = std::fs::remove_file(&record);
        match removed.and_then(|()| crate::postings::fsync_parent(&record)) {
            Err(error) if error.kind() != ErrorKind::NotFound => {
                Err(format!("remove {}: {error}", record.display()))
            }
            _ => Ok(()),
        }
    }
}

fn record_removal_in(root: &Path, shard_id: &str) -> Result<(), String> {
    check_path_component("shard id", shard_id)?;
    let removals = root.join(REMOVALS_DIR);
    create_dir_durably(&removals)?;
    let record = removals.join(shard_id);
    std::fs::File::create(&record)
        .and_then(|_| crate::postings::fsync_parent(&record))
        .map_err(|error| format!("record the removal at {}: {error}", record.display()))
}

/// State that the files of a placed copy are lost, as with a disk that was
/// replaced, which the agent cannot tell from one that is not mounted. It then
/// reports the copy as gone, and another one takes its place, without the
/// writes that only the lost one had. Refused while something is in the shard's
/// place. The agent can be running.
pub fn give_up_copy(data_dir: &Path, collection: &str, shard_id: &str) -> Result<(), String> {
    super::check_data_dir_layout(data_dir)?;
    check_path_component("shard id", shard_id)?;
    let root = collection_root(data_dir, collection)?;
    let place = root.join(SHARDS_DIR).join(shard_id);
    if !is_absent(&place) {
        return Err(format!(
            "shard {shard_id:?} is not given up: {} is there and can have writes that no other \
             copy has; move it away first",
            place.display()
        ));
    }
    record_removal_in(&root, shard_id)
}

/// Whether `plan` lists the removal of `copy`.
pub(crate) fn is_being_removed(copy: &ShardReplicaState, plan: &ClusterPlan) -> bool {
    plan.actions.iter().any(|action| {
        action.kind() == PlacementActionKind::DropReplica
            && action.shard_id == copy.shard_id
            && action.target_node_id == copy.node_id
    })
}

/// Whether `copy`, which node `node_id` does not serve, is one that the plane
/// takes for a copy there, and another node can take over from. If none can, a
/// report would only hide that the shard's rows are missing. The end of a
/// removal that is still listed tells the plane of it.
pub(crate) fn is_missed(node_id: &str, copy: &ShardReplicaState, plan: &ClusterPlan) -> bool {
    let is_active = |id: &str| {
        let mut nodes = plan.nodes.iter();
        nodes.any(|node| node.node_id == id && node.state() == ClusterNodeState::Active)
    };
    let can_take_over = |other: &ShardReplicaState| {
        other.shard_id == copy.shard_id
            && other.node_id != copy.node_id
            && other.ready
            && is_active(&other.node_id)
    };
    copy.node_id == node_id
        && (copy.ready || !copy.closed.is_empty())
        && !is_being_removed(copy, plan)
        && plan.replicas.iter().any(can_take_over)
}
