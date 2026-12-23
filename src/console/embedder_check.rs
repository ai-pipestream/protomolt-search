//! The start-up check of the console's embedder against the cluster: the
//! model and width the embedder reports must be the embedding every shard's
//! vector field holds, or every dense query the console builds from it would
//! be refused. The console refuses to start instead, naming both.

use super::*;
use crate::analyzer::EmbedderIdentity;
use crate::pb::{ShardHealth, VectorEmbedding};

impl Console {
    /// Compare the `--analysis` embedder with the embedding of every shard
    /// the coordinator's `ClusterHealth` reaches, primaries and replicas.
    /// `Ok(None)` when no embedder is configured: dense queries then use a
    /// pasted vector with its model typed. A shard that does not answer is
    /// not evidence either way and is named in the error only when no shard
    /// answers at all.
    pub async fn check_embedder(&self) -> Result<Option<EmbedderIdentity>, String> {
        let Some(addr) = self.ctx.analysis.as_deref() else {
            return Ok(None);
        };
        let identity = crate::analyzer::embedder_identity(addr, &self.ctx.embed)
            .await
            .map_err(|s| format!("--analysis {addr}: the embedder's model: {}", s.message()))?;
        let mut client = self.ctx.search_client(&self.ctx.coordinator)?;
        let health = client
            .cluster_health(ClusterHealthRequest::default())
            .await
            .map_err(|s| {
                format!(
                    "coordinator {}: ClusterHealth, needed to check the embedder's model: {}",
                    self.ctx.coordinator,
                    s.message()
                )
            })?
            .into_inner();
        check_targets(addr, &identity, &health.targets)?;
        Ok(Some(identity))
    }
}

/// Every answering target must hold `identity`'s model at its width, and at
/// least one must answer.
pub(super) fn check_targets(
    embedder: &str,
    identity: &EmbedderIdentity,
    targets: &[ShardHealth],
) -> Result<(), String> {
    let mut answered = 0usize;
    for target in targets {
        let Some(health) = target.health.as_ref().filter(|_| target.reachable) else {
            continue;
        };
        answered += 1;
        check_target(embedder, identity, target, health.vector_embedding.as_ref())?;
    }
    if answered == 0 {
        let silent: Vec<String> = targets
            .iter()
            .map(|t| format!("shard {} at {}: {}", t.shard, t.addr, t.error))
            .collect();
        return Err(format!(
            "no shard answered ClusterHealth, so the embedder's model {:?} could not be \
             checked against the cluster ({})",
            identity.model,
            if silent.is_empty() {
                "no targets".to_string()
            } else {
                silent.join("; ")
            }
        ));
    }
    Ok(())
}

fn check_target(
    embedder: &str,
    identity: &EmbedderIdentity,
    target: &ShardHealth,
    held: Option<&VectorEmbedding>,
) -> Result<(), String> {
    let role = if target.is_replica {
        "replica"
    } else {
        "shard"
    };
    let Some(held) = held else {
        return Err(format!(
            "{role} {} at {} states no embedding, so it refuses every vector read; the \
             console's embedder at {embedder} runs model {:?} ({} dimensions); a lexical-only \
             cluster needs no --analysis",
            target.shard, target.addr, identity.model, identity.dims
        ));
    };
    if held.model != identity.model || held.dims != identity.dims {
        return Err(format!(
            "the console's embedder at {embedder} runs model {:?} ({} dimensions), but {role} \
             {} at {} holds model {:?} ({} dimensions); every dense query built from this \
             embedder would be refused",
            identity.model, identity.dims, target.shard, target.addr, held.model, held.dims
        ));
    }
    Ok(())
}
