//! A copy is taken only where the node declares the vector field of the
//! source's mapped binding and states the embedding of its vectors.

use super::host::node_health;
use super::NodeAgent;
use crate::pb::{HealthResponse, PlacementAction, ShardReplicaState};

impl NodeAgent {
    /// Refuse, before any image is fetched, a copy of a source that this node
    /// could not serve: one whose mapped binding names another vector field
    /// than this node declares, or whose vectors came from another embedding
    /// than it states. The install would refuse the image, and the next round
    /// would fetch it again. The empty copy stays placed and not ready, so the
    /// plan makes the copy elsewhere, and the node takes its image once it
    /// starts with the source's settings. A source without a binding or a
    /// vector, or a node that states no embedding, is left to the check of the
    /// image itself, which is the one that counts.
    pub(super) async fn refuse_unservable_source(
        &self,
        action: &PlacementAction,
        source: &ShardReplicaState,
    ) -> Result<(), String> {
        // A source that does not answer is the fetch's to report.
        let Ok(live) = node_health(&source.addr, self.keepalive()).await else {
            return Ok(());
        };
        let refused = self
            .another_field(&live)
            .or_else(|| self.another_embedding(&live));
        match refused {
            None => Ok(()),
            Some(what) => Err(format!(
                "the source {} of shard {:?} {what}; no copy is taken here until node {:?} \
                 starts with the source's settings",
                source.addr, action.shard_id, self.inner.config.node_id
            )),
        }
    }

    /// How the source's mapped binding names another field than this node.
    fn another_field(&self, live: &HealthResponse) -> Option<String> {
        let declared = &self.inner.config.template.vector_field;
        let bound = &live.bound_vector_field;
        (!bound.is_empty() && bound != declared).then(|| {
            format!("is bound to vector field {bound:?}, but this node declares {declared:?} (--vector-field)")
        })
    }

    /// How the source's vectors came from another embedding than this node
    /// states.
    fn another_embedding(&self, live: &HealthResponse) -> Option<String> {
        let stated = self.inner.config.template.vector_embedding.as_ref()?;
        let held = live
            .vector_embedding
            .as_ref()
            .filter(|_| live.holds_vectors)?;
        (held != stated).then(|| {
            format!(
                "holds vectors of {}, but this node states {} (--vector-embedding-*)",
                crate::mapped_vector::describe(held),
                crate::mapped_vector::describe(stated)
            )
        })
    }
}
