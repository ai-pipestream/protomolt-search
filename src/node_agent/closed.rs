//! Placed shards whose files are on the node but did not open at start:
//! an unreadable record, a damaged log, a listener that did not bind. One
//! such shard leaves the others serving. The agent reports it by name to
//! the plane (`ShardReplicaState.closed`), which then routes nothing to
//! it, and no new shard takes the port it served on: neither the port its
//! record names nor any port the plane's last plan lists for another
//! shard on this node, which covers a record that cannot be read.

use std::collections::{BTreeMap, BTreeSet};

use crate::pb::{ClusterPlan, ReportShardRequest, ShardReplicaState};

use super::placed::listener_port;
use super::NodeAgent;

/// Why a placed shard is closed, and the port its record names when the
/// record could be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClosedShard {
    pub reason: String,
    pub port: Option<u16>,
}

impl NodeAgent {
    /// The placed shards that did not open, by shard id.
    pub fn closed_shards(&self) -> BTreeMap<String, ClosedShard> {
        self.inner.closed.lock().expect("closed lock").clone()
    }

    /// Record `shard_id` as closed, with a log line naming the reason.
    pub(super) fn close_shard(&self, shard_id: &str, reason: String, port: Option<u16>) {
        eprintln!(
            "node {:?}: placed shard {shard_id:?} is closed: {reason}; the other shards serve",
            self.inner.config.node_id
        );
        let shard = ClosedShard { reason, port };
        self.inner
            .closed
            .lock()
            .expect("closed lock")
            .insert(shard_id.to_string(), shard);
    }

    /// A shard that serves again is no longer closed.
    pub(super) fn reopened(&self, shard_id: &str) {
        self.inner
            .closed
            .lock()
            .expect("closed lock")
            .remove(shard_id);
    }

    /// Keep the ports the plan lists for this node's shards, so a new
    /// placement does not bind one that a route may still point at.
    pub(super) fn remember_plan_ports(&self, plan: &ClusterPlan) {
        let node_id = &self.inner.config.node_id;
        let ports = plan
            .replicas
            .iter()
            .filter(|replica| &replica.node_id == node_id)
            .filter_map(|replica| Some((listener_port(&replica.addr)?, replica.shard_id.clone())))
            .collect();
        *self.inner.plan_ports.lock().expect("plan ports lock") = ports;
    }

    /// Ports a new listener for `placing` must not take: those of closed
    /// shards, and those the last plan lists for another shard here.
    pub(super) fn reserved_ports(&self, placing: &str) -> BTreeSet<u16> {
        let mut ports: BTreeSet<u16> = self
            .inner
            .closed
            .lock()
            .expect("closed lock")
            .values()
            .filter_map(|shard| shard.port)
            .collect();
        let planned = self.inner.plan_ports.lock().expect("plan ports lock");
        ports.extend(
            planned
                .iter()
                .filter(|(_, shard_id)| shard_id.as_str() != placing)
                .map(|(port, _)| *port),
        );
        ports
    }

    /// Report every closed shard to the plane by name.
    pub(super) async fn report_closed(&self) -> Result<usize, String> {
        let closed = self.closed_shards();
        for (shard_id, shard) in &closed {
            let request = ReportShardRequest {
                node_id: self.inner.config.node_id.clone(),
                lease_token: 0,
                replica: Some(ShardReplicaState {
                    shard_id: shard_id.clone(),
                    node_id: self.inner.config.node_id.clone(),
                    collection: self.inner.config.collection.clone(),
                    closed: shard.reason.clone(),
                    ..Default::default()
                }),
                collection: self.inner.config.collection.clone(),
            };
            self.send_report(shard_id, request).await?;
        }
        Ok(closed.len())
    }
}
