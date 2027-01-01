//! The open's check that the embedding a shard's catalog records is the
//! one the node states.

use crate::node::*;

impl NodeServiceImpl {
    /// Refuse to open a shard whose catalog records another embedding than
    /// the one the node states (the mapped binding's, else the node's
    /// settings), or that holds vectors with no recorded embedding. Either
    /// open would serve the stored vectors under a model that did not make
    /// them. A shard without vectors and without a record opens as before.
    pub(in crate::node) fn check_catalog_embedding(&self) -> Result<(), String> {
        let guard = read_shard(&self.state);
        let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
            return Ok(());
        };
        let set = shard.snapshot();
        let shard_name = self.config.index_path.as_ref().map_or_else(
            || "this shard".to_string(),
            |p| format!("shard {}", p.display()),
        );
        // A stored binding states the embedding, and the node's settings
        // must state the same, for a placed copy as for a configured shard.
        let bound = guard
            .stored_vector_binding()
            .map_err(|status| status.message().to_string())?;
        if let Some(bound) = bound {
            guard
                .check_bound_embedding(&bound)
                .map_err(|status| format!("{shard_name}: {}", status.message()))?;
        }
        let stated = guard
            .stated_embedding()
            .map_err(|status| status.message().to_string())?;
        match (set.embedding(), stated) {
            (Some(held), Some(stated)) if held == stated => Ok(()),
            (Some(held), stated) => Err(format!(
                "{shard_name} holds vectors of {}, but this node states {}; correct the \
                 --vector-embedding-* settings to the shard's embedding, or rebuild the shard",
                crate::mapped_vector::describe(&held),
                stated.map_or_else(
                    || "no embedding".to_string(),
                    |s| crate::mapped_vector::describe(&s)
                )
            )),
            (None, stated) if set.holds_vectors() => Err(format!(
                "{shard_name} holds vectors but records no embedding, so which model made them \
                 cannot be shown (this node states {}); rebuild the shard, or, with the node \
                 stopped and only if the model that made them is known for certain, record it \
                 with record-embedding",
                stated.map_or_else(
                    || "no embedding".to_string(),
                    |s| crate::mapped_vector::describe(&s)
                )
            )),
            (None, _) => Ok(()),
        }
    }
}
