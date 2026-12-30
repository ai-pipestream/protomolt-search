//! Copies that the plane counts on and this node has removed.
//!
//! A copy whose files are missing is not taken for gone: its disk can be one
//! that is not mounted, and it can have writes that no other copy has. So the
//! agent keeps a record of each copy it removes, `<root>/removals/<shard_id>`,
//! until the plane knows of it or the shard is placed here again. A copy an
//! operator gave up has a second mark, `<root>/given_up/<shard_id>`, so that the
//! node can tell the plane apart from its own removals.

use std::path::{Path, PathBuf};

use crate::pb::{
    ClusterNodeState, ClusterPlan, PlacementActionKind, ShardReplicaRole, ShardReplicaState,
};

use super::files::{is_absent, leave_mark, names_in, remove_mark};
use super::reports::Turn;
use super::state::{check_path_component, collection_root, GIVEN_UP_DIR, REMOVALS_DIR, SHARDS_DIR};
use super::NodeAgent;

impl NodeAgent {
    /// Report each copy that this node has removed, and that `plan` still has
    /// as a ready one of it, as not ready, so that another copy takes its
    /// place, and each one that an operator gave up. The plane can count on a copy again while its node removes it.
    /// The answer names each report that failed.
    ///
    /// `served` is what the node served before it read `plan`: it serves a
    /// copy before the plane has it as ready, and stops only after the plane
    /// listed its removal or took the split of it.
    pub(super) async fn report_gone(&self, served: &[String], plan: &ClusterPlan) -> Vec<String> {
        let mut turn = self.turn().await;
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
                None => self.end_leftover(&mut turn, &shard_id, plan).await,
                Some(copy) if is_missed(node_id, copy, plan) || self.is_news(copy) => {
                    self.send_gone(&mut turn, copy).await
                }
                Some(_) => Ok(()),
            };
            failed.extend(ended.err());
        }
        failed
    }

    /// The plane has no such copy on record. It can still name one of a shard that a
    /// split or a merge has replaced, until it hears that an operator gave that up.
    async fn end_leftover(
        &self,
        turn: &mut Turn<'_>,
        shard_id: &str,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let mut replaced = plan.replaced_shards.iter();
        let replaced = replaced.find(|it| it.shard_id == shard_id);
        if let Some(replaced) = replaced.filter(|_| self.is_given_up(shard_id)) {
            let copy = ShardReplicaState {
                shard_id: shard_id.to_string(),
                node_id: self.inner.config.node_id.clone(),
                collection: self.inner.config.collection.clone(),
                generation: replaced.generation,
                hash_lo: replaced.hash_lo,
                hash_hi: replaced.hash_hi,
                slot_offset: replaced.slot_offset,
                ..Default::default()
            };
            self.send_gone(turn, &copy).await?;
        }
        self.forget_removal(shard_id)
    }

    async fn send_gone(&self, turn: &mut Turn<'_>, copy: &ShardReplicaState) -> Result<(), String> {
        eprintln!(
            "node {:?}: shard {:?} was removed here, but the plane has a ready copy of this \
             node at {}; reporting it as not ready",
            copy.node_id, copy.shard_id, copy.addr
        );
        let gone = ShardReplicaState {
            ready: false,
            closed: String::new(),
            removed: true,
            given_up: self.is_given_up(&copy.shard_id),
            // The plane can have made another copy the primary since.
            role: ShardReplicaRole::Replica as i32,
            ..copy.clone()
        };
        let look = || async {
            let is_gone = self.served(&copy.shard_id).is_none();
            Ok(is_gone.then(|| gone.clone()))
        };
        self.send_report(turn, look).await.map(drop)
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
        // Once the plane hears of the removal, another copy takes over.
        self.inner.grants.give_up(shard_id);
        record_removal_in(&self.root()?, shard_id)
    }

    /// The plane knows of the removal, or the shard is placed here again.
    pub(super) fn forget_removal(&self, shard_id: &str) -> Result<(), String> {
        check_path_component("shard id", shard_id)?;
        remove_mark(&self.root()?.join(GIVEN_UP_DIR).join(shard_id))?;
        remove_mark(&self.removal(shard_id)?)
    }

    /// Whether an operator gave up the copy of the shard here (give-up-copy).
    pub(crate) fn is_given_up(&self, shard_id: &str) -> bool {
        let given_up = |root: PathBuf| root.join(GIVEN_UP_DIR).join(shard_id);
        check_path_component("shard id", shard_id).is_ok()
            && self.root().is_ok_and(|root| given_up(root).is_file())
    }

    /// Whether an operator gave `copy` up and the plane does not have it so. It hears of
    /// that also when it knows of the removal, had the copy as not ready, or has no
    /// other node that can take over: the copy has no rows, and an image or a backup
    /// can open the shard elsewhere.
    fn is_news(&self, copy: &ShardReplicaState) -> bool {
        copy.node_id == self.inner.config.node_id
            && !copy.given_up
            && self.is_given_up(&copy.shard_id)
    }
}

fn record_removal_in(root: &Path, shard_id: &str) -> Result<(), String> {
    check_path_component("shard id", shard_id)?;
    let recorded = leave_mark(&root.join(REMOVALS_DIR).join(shard_id));
    recorded.map_err(|error| format!("record the removal: {error}"))
}

/// State that the files of a copy are lost, as with a disk that was replaced,
/// which the agent cannot tell from one that is not mounted. It then reports a
/// placed copy as gone, and another one takes its place, without the writes that
/// only the lost one had. A shard from the node's configuration that began anew
/// goes on as an empty one if no other node has a copy. Refused while something is
/// in the place of a placed one. The agent can be running.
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
    let given_up = leave_mark(&root.join(GIVEN_UP_DIR).join(shard_id));
    given_up.map_err(|error| format!("record the give-up: {error}"))?;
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
