//! A shard from the node's configuration that is not the one that the plane knows.
//!
//! A node opens such a shard with what is on the disk. When the disk is new, or not
//! mounted, that is nothing, and the shard begins anew. It must not stand for the
//! one that the cluster has: a search would find nothing in it, and the good copies
//! would take their rows from it. A placed shard whose files are gone is not opened
//! at all ([`super::closed`]).

use crate::node::NodeServiceImpl;
use crate::pb::{ClusterPlan, HealthResponse, ShardReplicaState};

use super::{NodeAgent, ServedShard};

/// Close a new shard from the configuration until its agent has read whether the plane
/// knows of its rows. Nobody may find it empty before that, and the plane can be away.
/// Call it before the shard listens. A shard without a range is left alone, because the
/// plane does not know it.
pub fn wait_for_the_plan(shard_id: &str, hash_range: Option<(u64, u64)>, node: &NodeServiceImpl) {
    if hash_range.is_some() && node.is_new() {
        node.close_for(Some(format!(
            "shard {shard_id:?} has no files here, and its node has not read yet whether the \
             control plane knows of its rows. Try again once the node has reached it"
        )));
    }
}

/// Whether a shard that names the first log `own` lacks the rows of the one that
/// names `known`. One that began with rows from before its first log names none, and
/// nothing can be said of it.
pub(super) fn is_another(own: &str, known: &str) -> bool {
    !own.is_empty() && own != known
}

/// Fail if the image is of a shard that began anew, for a copy that has the rows of
/// the one before. They can be the last ones that there are.
pub(super) fn check_same_shard(
    shard_id: &str,
    node: &NodeServiceImpl,
    image: &str,
) -> Result<(), String> {
    match is_another(image, &node.first_log_id()) {
        false => Ok(()),
        true => Err(format!(
            "the primary of shard {shard_id:?} began anew without the rows that the copy here \
             has, so the copy keeps them. If they are not needed any more, give it up"
        )),
    }
}

impl NodeAgent {
    /// Close `shard` if it began anew while `plan` has a copy of the one that it
    /// should be, and open it if not. Returns whether it is closed.
    pub(super) fn close_if_begun_anew(
        &self,
        shard: &ServedShard,
        plan: &ClusterPlan,
        health: &HealthResponse,
    ) -> Result<bool, String> {
        if shard.placed.is_some() {
            return Ok(false);
        }
        let reason = self.begun_anew(&shard.shard_id, plan, &health.wal_first_log_id)?;
        if let Some(reason) = reason
            .as_ref()
            .filter(|_| shard.node.closed_for().is_none())
        {
            eprintln!("node {:?}: {reason}", self.inner.config.node_id);
        }
        let is_closed = reason.is_some();
        shard.node.close_for(reason);
        Ok(is_closed)
    }

    /// What the node says of its copy `record`, which [`Self::close_if_begun_anew`]
    /// has closed. The plane still knows from the last report what the copy had. Once
    /// that is given up, another one can take over.
    pub(super) fn without_its_rows(
        &self,
        shard: &ServedShard,
        record: &ShardReplicaState,
    ) -> ShardReplicaState {
        let is_given_up = self.is_given_up(&shard.shard_id);
        let closed = shard.node.closed_for().filter(|_| !is_given_up);
        ShardReplicaState {
            ready: false,
            closed: closed.unwrap_or_default(),
            removed: is_given_up,
            given_up: is_given_up,
            ..record.clone()
        }
    }

    /// Without a copy on record this is a new shard. An operator can say that the one
    /// here is lost for good ([`super::give_up_copy`]), and then the others count.
    fn begun_anew(
        &self,
        shard_id: &str,
        plan: &ClusterPlan,
        first_log_id: &str,
    ) -> Result<Option<String>, String> {
        let node_id = &self.inner.config.node_id;
        let is_given_up = self.is_given_up(shard_id);
        let is_here = |copy: &&ShardReplicaState| &copy.node_id == node_id;
        let has_log = |copy: &&ShardReplicaState| copy.log_position.is_some();
        let copies = plan.replicas.iter().filter(|it| it.shard_id == shard_id);
        let (others, same): (Vec<_>, Vec<_>) = copies.filter(has_log).partition(|copy| {
            let position = copy.log_position.as_ref();
            position.is_some_and(|it| is_another(first_log_id, &it.first_log_id))
        });
        if !same.is_empty() {
            if is_given_up && same.iter().any(is_here) {
                // The plane has the new shard, and that one can be lost, too.
                self.forget_removal(shard_id)?;
            }
            return Ok(None);
        }
        let counts = |copy: &&ShardReplicaState| !copy.removed && !(is_given_up && is_here(copy));
        let is_known = others.iter().any(counts);
        Ok(is_known.then(|| {
            format!(
                "node {node_id:?} found no files of shard {shard_id:?} and began it anew, without \
                 the rows that the control plane knows of. If its disk is not mounted, mount it \
                 and start the node again. If the files are lost, install an image of another \
                 copy or of a backup here. To begin with an empty shard, run give-up-copy for it \
                 on this node, which counts once no other node has a copy"
            )
        }))
    }
}
