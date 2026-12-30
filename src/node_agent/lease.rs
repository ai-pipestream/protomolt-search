//! The lease of the node, and the writes of clients that it may take with it.

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tokio::sync::MutexGuard;
use tonic::{Code, Response, Status};

use crate::node::{HostTime, NodeServiceImpl};
use crate::pb::{
    ClusterPlan, NodeLease, PlacementActionKind, RegisterNodeRequest, RenewNodeLeaseRequest,
};

use super::lifecycle::renew_interval;
use super::NodeAgent;

/// Nobody else asks for a lease meanwhile. The answers would come in any order, and
/// the node could go by one that the plane has replaced.
type AsksAlone<'a> = MutexGuard<'a, ()>;

/// Take nothing from the clients of a configured shard before an agent has a lease
/// that says so. Call it with [`super::restore_fences`]. A shard without a range is
/// left alone: the plane does not know it, so it cannot give it to another node.
pub fn wait_for_a_lease(shard_id: &str, hash_range: Option<(u64, u64)>, node: &NodeServiceImpl) {
    if hash_range.is_some() {
        node.go_by_grants(shard_id, &Arc::default());
    }
}

impl NodeAgent {
    /// `RegisterNode`: a fresh lease for this node at its address.
    pub async fn register(&self) -> Result<NodeLease, String> {
        let alone = self.inner.asks_for_a_lease.lock().await;
        let first = self.register_alone(&alone).await?;
        self.confirm(&alone, first).await
    }

    async fn register_alone(&self, _alone: &AsksAlone<'_>) -> Result<(NodeLease, bool), String> {
        let config = &self.inner.config;
        let mut control = self.control().await?;
        let request = RegisterNodeRequest {
            node_id: config.node_id.clone(),
            addr: config.node_addr.clone(),
            capacity: Some(self.capacity()),
            lease_ms: config.lease_ms,
            collection: config.collection.clone(),
            grants_revision: self.heard(),
        };
        let asked = self.inner.grants.now();
        let answer = self.in_time(control.register_node(request)).await;
        let lease = answer
            .map_err(|status| format!("register node {:?}: {status}", config.node_id))?
            .into_inner();
        let taken = self.go_by(lease, asked)?;
        self.inner
            .stats
            .registrations
            .fetch_add(1, Ordering::Relaxed);
        Ok(taken)
    }

    /// `RenewNodeLease`; a lease the plane no longer holds re-registers.
    pub async fn renew(&self) -> Result<NodeLease, String> {
        let alone = self.inner.asks_for_a_lease.lock().await;
        let first = self.renew_alone(&alone).await?;
        self.confirm(&alone, first).await
    }

    /// Ask for another lease for as long as the last one took something back. The
    /// plane gives that to another node only once it hears that this one has the
    /// lease, and the shard takes no writes until then.
    async fn confirm(
        &self,
        alone: &AsksAlone<'_>,
        (mut lease, mut takes_back): (NodeLease, bool),
    ) -> Result<NodeLease, String> {
        while takes_back {
            (lease, takes_back) = self.renew_alone(alone).await?;
        }
        Ok(lease)
    }

    async fn renew_alone(&self, alone: &AsksAlone<'_>) -> Result<(NodeLease, bool), String> {
        let Some(lease) = self.lease() else {
            return self.register_alone(alone).await;
        };
        let config = &self.inner.config;
        let mut control = self.control().await?;
        let request = RenewNodeLeaseRequest {
            node_id: config.node_id.clone(),
            lease_token: lease.lease_token,
            capacity: Some(self.capacity()),
            lease_ms: config.lease_ms,
            collection: config.collection.clone(),
            grants_revision: self.heard(),
        };
        let asked = self.inner.grants.now();
        match self.in_time(control.renew_node_lease(request)).await {
            Ok(renewed) => {
                let renewed = self.go_by(renewed.into_inner(), asked)?;
                self.inner.stats.renewals.fetch_add(1, Ordering::Relaxed);
                Ok(renewed)
            }
            Err(status) if matches!(status.code(), Code::NotFound | Code::FailedPrecondition) => {
                eprintln!(
                    "node {:?}: lease not renewable ({}); registering again",
                    config.node_id,
                    status.message()
                );
                self.register_alone(alone).await
            }
            Err(status) => Err(format!(
                "renew lease of node {:?}: {status}",
                config.node_id
            )),
        }
    }

    pub(super) async fn lease_token(&self) -> Result<u64, String> {
        match self.lease() {
            Some(lease) => Ok(lease.lease_token),
            None => self.register().await.map(|lease| lease.lease_token),
        }
    }

    /// The revision of the lease that the node goes by.
    fn heard(&self) -> u64 {
        self.lease().map_or(0, |lease| lease.control_revision)
    }

    /// The answer to a call, while there is still time for another one before the
    /// node's lease ends. A call can hang for as long as the network drops what it
    /// sends, and the next one takes a connection of its own. Without a lease it has
    /// for as long as a connection may be silent.
    async fn in_time<T>(
        &self,
        call: impl Future<Output = Result<Response<T>, Status>>,
    ) -> Result<Response<T>, Status> {
        let keepalive = self.inner.config.keepalive;
        let limit = match self.lease() {
            Some(lease) => renew_interval(lease.lease_ms),
            None => keepalive.interval + keepalive.timeout,
        };
        let answer = tokio::time::timeout(limit, call).await;
        answer.unwrap_or_else(|_| {
            *self.inner.control.lock().expect("control lock") = None;
            Err(Status::deadline_exceeded(format!(
                "no answer within {limit:?}"
            )))
        })
    }

    /// Take the writes that `lease` grants, for which the node asked at `asked`, and
    /// no others. Whether it takes something back.
    fn go_by(&self, lease: NodeLease, asked: HostTime) -> Result<(NodeLease, bool), String> {
        let lease = with_length(lease)?;
        *self.inner.lease.lock().expect("lease lock") = Some(lease.clone());
        let takes_back = self.inner.grants.go_by(&lease, asked);
        Ok((lease, takes_back))
    }

    /// Renew the lease at once when `plan` has something for the node that this one
    /// does not say: a primary copy here that takes no writes yet, or another copy
    /// of a shard that goes on here without a lease. When that fails, the next
    /// renewal brings it.
    pub(super) async fn take_what_is_due(&self, plan: &ClusterPlan) {
        let is_due = |shard_id: &String| match self.inner.grants.of(shard_id) {
            None => self.is_primary_of(shard_id, plan),
            Some(outlasts) => outlasts && self.has_another_copy(shard_id, plan),
        };
        if !self.shard_ids().iter().any(is_due) {
            return;
        }
        if let Err(error) = self.renew().await {
            eprintln!("node {:?}: {error}", self.inner.config.node_id);
        }
    }

    /// Whether another node has a copy, or is to have one.
    fn has_another_copy(&self, shard_id: &str, plan: &ClusterPlan) -> bool {
        let node_id = &self.inner.config.node_id;
        let mut copies = plan.replicas.iter();
        let mut actions = plan.actions.iter();
        copies.any(|it| it.shard_id == shard_id && it.node_id != *node_id && !it.removed)
            || actions
                .any(|it| it.shard_id == shard_id && it.kind() == PlacementActionKind::CopyReplica)
    }
}

/// A lease the node takes: one that states its length. Renewals are
/// timed from the length alone, so a lease without one is not stored
/// and the call fails, in place of renewing on a guess. A control plane
/// built before leases stated their length sends none.
fn with_length(lease: NodeLease) -> Result<NodeLease, String> {
    if lease.lease_ms == 0 {
        return Err(format!(
            "the control plane granted node {:?} a lease that states no length \
             (a control plane older than this node sends none)",
            lease.node_id
        ));
    }
    Ok(lease)
}
