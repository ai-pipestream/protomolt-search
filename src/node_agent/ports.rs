//! The listener ports of placed shards. A shard keeps the port it bound first,
//! and a new one passes over every port that another shard on the node has or
//! remembers, also while that one is closed: routes can still lead there.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Error, ErrorKind};
use std::net::SocketAddr;

use tokio::net::TcpListener;

use crate::listener::OwnedListener;
use crate::pb::ClusterPlan;

use super::closed::ClosedShard;
use super::files::names_in;
use super::state::{NAMED_ROOTS, SHARDS_DIR, UNNAMED_ROOT};
use super::{NodeAgent, PlacedShard};

/// The port of a listener address (`http(s)://host:port`).
pub(super) fn listener_port(addr: &str) -> Option<u16> {
    addr.rsplit_once(':')?.1.parse().ok()
}

impl NodeAgent {
    /// The listener of `placed`: on the port it bound before, else on a port
    /// that no shard of the node has or remembers. The first one can be taken
    /// for a while, so the shard is tried again.
    pub(super) async fn bind_replica_listener(
        &self,
        placed: &PlacedShard,
    ) -> Result<OwnedListener, ClosedShard> {
        let listener = match placed.port {
            0 => self.bind_new_port(&placed.shard_id).await,
            port => self.bind_port(port).await.map_err(|error| (port, error)),
        };
        listener.map_err(|(port, error)| {
            let ip = self.inner.config.replica_listen.ip();
            ClosedShard::for_now(format!(
                "bind replica listener {ip}:{port} for shard {:?}: {error}",
                placed.shard_id
            ))
        })
    }

    async fn bind_port(&self, port: u16) -> std::io::Result<OwnedListener> {
        let addr = SocketAddr::new(self.inner.config.replica_listen.ip(), port);
        TcpListener::bind(addr).await.map(OwnedListener::from)
    }

    /// The lowest port from the configured one up that binds and is not taken,
    /// or any such port when that is 0. An error comes with the port it is of.
    async fn bind_new_port(&self, shard_id: &str) -> Result<OwnedListener, (u16, Error)> {
        let first = self.inner.config.replica_listen.port();
        let taken = self.taken_ports(shard_id).map_err(|error| (first, error))?;
        if first == 0 {
            return self.bind_any_port(&taken).await.map_err(|error| (0, error));
        }
        for port in (first..=u16::MAX).filter(|port| !taken.contains(port)) {
            match self.bind_port(port).await {
                Err(error) if error.kind() == ErrorKind::AddrInUse => {}
                listener => return listener.map_err(|error| (port, error)),
            }
        }
        Err((first, Error::other("every port from there up is in use")))
    }

    async fn bind_any_port(&self, taken: &BTreeSet<u16>) -> std::io::Result<OwnedListener> {
        // Each stays bound, or the system could offer it once more.
        let mut passed_over = Vec::new();
        loop {
            let listener = self.bind_port(0).await?;
            if !taken.contains(&listener.local_addr()?.port()) {
                return Ok(listener);
            }
            passed_over.push(listener);
        }
    }

    /// The ports that a new listener for `shard_id` must not take: those of
    /// this agent's served shards, those that the plan last read lists for its
    /// other shards on this node, and those that a placed shard of any
    /// collection remembers. The plan has the port of a shard whose record
    /// cannot be read. A removed shard is in none of these soon after.
    fn taken_ports(&self, shard_id: &str) -> std::io::Result<BTreeSet<u16>> {
        let mut taken = self.remembered_ports().map_err(Error::other)?;
        let served = self.shards();
        taken.extend(served.values().filter_map(|it| listener_port(&it.addr)));
        drop(served);
        let planned = self.inner.plan_ports.lock().expect("plan ports lock");
        let others = planned.iter().filter(|(_, listed)| *listed != shard_id);
        taken.extend(others.map(|(port, _)| port));
        Ok(taken)
    }

    /// The port in each record of a placed shard under the data directory.
    fn remembered_ports(&self) -> Result<BTreeSet<u16>, String> {
        let data_dir = &self.inner.config.data_dir;
        let named = data_dir.join(NAMED_ROOTS);
        let mut roots = vec![data_dir.join(UNNAMED_ROOT)];
        roots.extend(names_in(&named)?.into_iter().map(|name| named.join(name)));
        let mut ports = BTreeSet::new();
        for shards in roots.iter().map(|root| root.join(SHARDS_DIR)) {
            for shard_id in names_in(&shards)? {
                if let Ok(Some(placed)) = PlacedShard::load(&shards.join(shard_id)) {
                    ports.extend((placed.port != 0).then_some(placed.port));
                }
            }
        }
        Ok(ports)
    }

    /// Keep the ports that `plan` lists for this node's shards.
    pub(super) fn remember_plan_ports(&self, plan: &ClusterPlan) {
        let node_id = &self.inner.config.node_id;
        let copies = plan.replicas.iter().filter(|copy| &copy.node_id == node_id);
        let ports: BTreeMap<u16, String> = copies
            .filter_map(|copy| Some((listener_port(&copy.addr)?, copy.shard_id.clone())))
            .collect();
        *self.inner.plan_ports.lock().expect("plan ports lock") = ports;
    }
}
