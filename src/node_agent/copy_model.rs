//! A copy is taken only where the node states the embedding of the
//! source's vectors.

use super::closed::ClosedShard;
use super::host::node_health;
use super::NodeAgent;
use crate::pb::{PlacementAction, ShardReplicaState};

impl NodeAgent {
    /// Refuse, before any image is fetched, a copy of a source whose vectors
    /// came from another embedding than this node states: the install would
    /// refuse the image, and the next round would fetch it again. The copy
    /// is closed here with the reason, so the plan names it and places the
    /// copy elsewhere; it opens once the node starts with the source's
    /// embedding. A source without vectors, or one or a node that states
    /// none, is left to the check of the image itself, which is the one that
    /// counts.
    pub(super) async fn refuse_another_embedding(
        &self,
        action: &PlacementAction,
        source: &ShardReplicaState,
    ) -> Result<(), String> {
        let Some(stated) = &self.inner.config.template.vector_embedding else {
            return Ok(());
        };
        // A source that does not answer is the fetch's to report.
        let Ok(live) = node_health(&source.addr, self.keepalive()).await else {
            return Ok(());
        };
        let Some(held) = live.vector_embedding.filter(|_| live.num_vectors > 0) else {
            return Ok(());
        };
        if &held == stated {
            return Ok(());
        }
        let reason = format!(
            "the source {} of shard {:?} holds vectors of {}, but node {:?} states {}; no copy \
             is taken here until the node states the source's embedding \
             (--vector-embedding-*)",
            source.addr,
            action.shard_id,
            crate::mapped_vector::describe(&held),
            self.inner.config.node_id,
            crate::mapped_vector::describe(stated)
        );
        if self.served(&action.shard_id).is_none() {
            self.close_shard(&action.shard_id, ClosedShard::from(reason.clone()));
        }
        Err(reason)
    }
}
