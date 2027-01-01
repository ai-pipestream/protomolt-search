//! Node membership in the control plane: register, renew the lease, report every served
//! shard, and run the worker that executes the plan's actions assigned
//! to this node — `COPY_REPLICA` bootstraps a replica under `--data-dir`
//! from the primary's `StreamSnapshot` and catches its WAL tail up with
//! `replication::sync_once`; `DROP_REPLICA` removes a retired copy;
//! `SPLIT_SHARD` splits a primary served here into two children.
//!
//! One agent serves one collection: the shards it reports and the plane
//! it talks to belong to that collection. The serving binary starts one
//! per collection its shards name.

mod began_anew;
#[cfg(test)]
mod called_off_tests;
mod closed;
#[cfg(test)]
mod closed_report_tests;
#[cfg(test)]
mod closed_tests;
#[cfg(test)]
mod collection_root_tests;
mod connections;
mod control;
mod copy;
#[cfg(test)]
mod cut_off_round_tests;
#[cfg(test)]
mod cut_off_tests;
#[cfg(test)]
mod empty_start_tests;
mod files;
#[cfg(test)]
mod first_write_tests;
#[cfg(test)]
mod given_up_tests;
pub(crate) mod gone;
#[cfg(test)]
mod gone_tests;
pub(crate) mod host;
mod image;
#[cfg(test)]
mod kept_back_tests;
mod last_rows;
mod layout;
#[cfg(test)]
mod layout_tests;
#[cfg(test)]
mod lead_race_tests;
mod leading;
mod leaving;
#[cfg(test)]
mod leaving_tests;
#[cfg(test)]
mod log_position_tests;
#[cfg(test)]
mod merged_name_tests;
#[cfg(test)]
mod old_copy_tests;
#[cfg(test)]
mod old_log_tests;
#[cfg(test)]
mod other_rows_tests;
#[cfg(test)]
mod plane_restart_tests;
#[cfg(test)]
mod replaced_copy_tests;
#[cfg(test)]
mod replaced_generation_tests;
#[cfg(test)]
mod restored_plane_tests;
#[cfg(test)]
mod takeover_report_tests;
#[cfg(test)]
mod takeover_tests;

/// The control state of hand-made test plans.
#[cfg(test)]
const TEST_STATE: &str = "a control state of a test";

/// An empty plan of [`TEST_STATE`].
#[cfg(test)]
fn named_plan() -> crate::pb::ClusterPlan {
    crate::pb::ClusterPlan {
        control_history: TEST_STATE.into(),
        ..Default::default()
    }
}
#[cfg(test)]
mod failover_return_tests;
#[cfg(test)]
mod lead_tests;
mod lease;
mod lifecycle;
#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod lost_rows_tests;
pub(crate) mod moves;
#[cfg(test)]
mod moves_given_up_tests;
#[cfg(test)]
mod moves_open_row_tests;
#[cfg(test)]
mod moves_order_tests;
#[cfg(test)]
mod moves_plan_tests;
#[cfg(test)]
mod moves_round_tests;
#[cfg(test)]
mod moves_tests;
#[cfg(test)]
mod named_log_tests;
mod overwrite;
#[cfg(test)]
mod overwrite_tests;
mod placed;
#[cfg(test)]
mod placed_tests;
mod ports;
#[cfg(test)]
mod ports_tests;
mod reopen;
mod replaced;
#[cfg(test)]
mod report_tests;
mod reports;
#[cfg(test)]
mod restore_tests;
mod roles;
mod split;
mod state;
#[cfg(test)]
mod stop_tests;
mod takeover_report;
#[cfg(test)]
mod turn_tests;
mod worker;
#[cfg(test)]
mod worker_tests;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use crate::http2::Channel;
use tokio::sync::Notify;

use crate::node::{NodeConfig, NodeServiceImpl, WriteGrants};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::NodeLease;

pub use self::began_anew::wait_for_the_plan;
pub use self::closed::ClosedShard;
pub use self::gone::give_up_copy;
pub use self::host::{filesystem_bytes, fingerprint_string, memory_bytes, shard_bytes};
use self::last_rows::Asks;
pub use self::layout::check_data_dir_layout;
pub use self::lease::wait_for_a_lease;
pub use self::split::restore_fences;
use self::state::check_path_component;
pub use self::state::{
    collection_root, set_placed_slot_limit, PlacedShard, SplitChild, SplitState,
};
pub use crate::slot_range::rows_of;

/// What a node needs to be a member (`--node-id`, `--control-addr`,
/// `--failure-domain`, `--data-dir`, and the listener knobs).
#[derive(Clone)]
pub struct NodeAgentConfig {
    pub node_id: String,
    /// The coordinator's ClusterControl endpoint (`http(s)://host:port`).
    pub control_addr: String,
    /// The collection this agent's shards belong to; empty for the
    /// unnamed dataset.
    pub collection: String,
    pub failure_domain: String,
    /// Where dynamically placed shards live: `<data-dir>/<shard_id>/`.
    pub data_dir: PathBuf,
    /// The address registered for the node.
    pub node_addr: String,
    /// The host part of every listener address this node advertises.
    pub advertise_host: String,
    /// Where replica listeners bind: the interface, and the first port
    /// (0 lets the OS choose; a bound port is remembered per shard, and a
    /// new shard takes the lowest port from the first that none of this
    /// agent's shards holds and that binds).
    pub replica_listen: SocketAddr,
    /// Requested lease; 0 takes the plane's policy.
    pub lease_ms: u64,
    /// Shard report timer.
    pub report_ms: u64,
    /// Worker interval: how often the plan is read for assigned actions.
    pub reconcile_ms: u64,
    /// A replica is caught up when the primary's WAL watermark is at most
    /// this many clocks ahead of the replica's cursor.
    pub lag_bound: u64,
    /// The thread count reported as search capacity (0: half the cores).
    pub scan_parallel: usize,
    /// The configuration a NEW dynamically placed shard is opened with;
    /// `index_path`, `slot_offset`, `collection`, and `wal` are set per
    /// shard.
    pub template: NodeConfig,
    pub phrase_index: Option<Arc<crate::phrases::PhraseIndex>>,
    /// Listener TLS for placed replicas (the node listeners' material).
    pub tls: Option<crate::security::ServerTls>,
    pub max_message_bytes: usize,
    /// Keepalive of the placed replicas' listeners.
    pub keepalive: crate::http2::Keepalive,
}

/// One shard this node serves and reports.
pub struct ServedShard {
    pub shard_id: String,
    pub node: NodeServiceImpl,
    /// The listener address, `http(s)://host:port`.
    pub addr: String,
    /// The hash range from the configuration, when given.
    pub hash_range: Option<(u64, u64)>,
    /// `Some` for a shard the worker placed under `--data-dir`.
    pub placed: Option<PlacedShard>,
    /// The server task of a placed shard (a configured shard's server
    /// belongs to the binary).
    server: Option<tokio::task::JoinHandle<()>>,
    /// Ends the placed shard's accepted connections; the server task
    /// alone would close only its listener.
    connections: Option<connections::ConnectionCloser>,
    /// The UDP signal lane of a placed shard, on its listener's port.
    signal_lane: Option<tokio::task::JoinHandle<()>>,
    /// Brings back the rows that the last stop kept in the log of a placed
    /// shard.
    restoration: Option<tokio::task::JoinHandle<()>>,
}

impl ServedShard {
    /// A shard from the process configuration.
    pub fn configured(
        shard_id: impl Into<String>,
        node: NodeServiceImpl,
        addr: impl Into<String>,
        hash_range: Option<(u64, u64)>,
    ) -> Self {
        ServedShard {
            shard_id: shard_id.into(),
            node,
            addr: crate::config::normalize_addr(addr.into()),
            hash_range,
            placed: None,
            server: None,
            connections: None,
            signal_lane: None,
            restoration: None,
        }
    }

    /// A copy of the shard's handles without its tasks, for work done
    /// outside the shards lock.
    fn snapshot(&self) -> ServedShard {
        ServedShard {
            shard_id: self.shard_id.clone(),
            node: self.node.clone(),
            addr: self.addr.clone(),
            hash_range: self.hash_range,
            placed: self.placed.clone(),
            server: None,
            connections: None,
            signal_lane: None,
            restoration: None,
        }
    }
}

/// Counters a test or an operator reads to see what the agent did.
#[derive(Default)]
pub struct AgentStats {
    pub registrations: AtomicU64,
    pub renewals: AtomicU64,
    pub reports: AtomicU64,
    pub installs: AtomicU64,
    pub copies_completed: AtomicU64,
    /// Completions the worker held back because the source had moved
    /// since the last catch-up: it synced again first.
    pub stale_resyncs: AtomicU64,
    /// Completions the plane refused because its record of the source
    /// differed from what the copy had; retried on a later tick.
    pub completion_refusals: AtomicU64,
    pub drops_completed: AtomicU64,
    /// Splits this worker built, caught up, fenced, and completed.
    pub splits_completed: AtomicU64,
    pub unhandled_actions: AtomicU64,
}

/// A point of a step where a test can wait or act, once.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum TestPoint {
    /// Right after an image is swapped in, before that is written down.
    AfterSwap,
    /// Before the new primary asks the old one whether it has rows of its own.
    BeforeTheQuestion,
    /// After a closed shard has told the plane that it opens again, before it
    /// leads.
    BeforeTheReopenedLeads,
}

/// A hook a test installs to interleave work with the worker.
pub type Hook = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

struct Inner {
    config: NodeAgentConfig,
    shards: Mutex<BTreeMap<String, ServedShard>>,
    lease: Mutex<Option<NodeLease>>,
    /// The writes of clients that the node takes with it.
    grants: Arc<WriteGrants>,
    /// Held by whoever asks for a lease.
    asks_for_a_lease: tokio::sync::Mutex<()>,
    control: Mutex<Option<ClusterControlClient<Channel>>>,
    /// The number of what the plane was told last ([`reports::Turn`]).
    told: tokio::sync::Mutex<u64>,
    /// The plan revision by which the role of each shard here was set last
    /// ([`roles::Role`]).
    roles: std::sync::Mutex<roles::Records>,
    /// The control states the agent has followed ([`roles::Followed`]).
    followed: std::sync::Mutex<Option<roles::Followed>>,
    stats: AgentStats,
    flush_notify: Arc<Notify>,
    /// Actions logged as unhandled, by id, so the log says it once.
    unhandled: Mutex<BTreeSet<u64>>,
    /// Shards whose hash range is unknown, logged once each.
    unranged: Mutex<BTreeSet<String>>,
    /// The placed shards that did not open, by shard id.
    closed: Mutex<BTreeMap<String, ClosedShard>>,
    /// The ports that the plan last read lists for this node's shards.
    plan_ports: Mutex<BTreeMap<u16, String>>,
    /// The shards that are served no more and whose files are still worked on.
    leaving: Mutex<BTreeMap<String, leaving::Leaving>>,
    /// How the copy of each shard that moves here has asked for the last rows.
    asks: Mutex<BTreeMap<String, Asks>>,
    /// Awaited right before a COPY_REPLICA completion is sent.
    before_complete: Mutex<Option<Hook>>,
    /// Awaited right before an image is laid in, in tests.
    #[cfg(test)]
    before_install: Mutex<Option<Hook>>,
    /// Awaited at named points of a step, in tests: `TestPoint`.
    #[cfg(test)]
    at_points: Mutex<BTreeMap<TestPoint, Hook>>,
    /// The bytes of the disk and those in use, for a test in which a copy has to go
    /// to a certain node. All its nodes are on one disk, and others write there.
    #[cfg(any(test, feature = "test-disk"))]
    disk: std::sync::OnceLock<(u64, u64)>,
}

/// The node's membership: lease, reports, and the worker.
#[derive(Clone)]
pub struct NodeAgent {
    inner: Arc<Inner>,
}

/// How many catch-up rounds a bootstrap runs before it gives the tick
/// back (the next tick continues from the persisted cursor).
const CATCH_UP_ROUNDS: u32 = 64;
/// Completion attempts per tick after the copy is caught up.
const COMPLETION_ROUNDS: u32 = 4;

impl NodeAgent {
    /// An agent over the configured shards. Placed shards under
    /// `data_dir` are reopened and served by [`Self::open_placed`]. A caller
    /// whose shards serve already has called [`restore_fences`] first.
    pub fn new(config: NodeAgentConfig, shards: Vec<ServedShard>) -> Self {
        let grants = Arc::new(WriteGrants::default());
        for shard in &shards {
            let (data_dir, collection) = (&config.data_dir, &config.collection);
            restore_fences(data_dir, collection, &shard.shard_id, &shard.node);
            if shard.hash_range.is_some() {
                shard.node.go_by_grants(&shard.shard_id, &grants);
            }
        }
        let shards = shards
            .into_iter()
            .filter(|shard| !retired_by_split(&config, &shard.shard_id))
            .map(|shard| (shard.shard_id.clone(), shard))
            .collect();
        let agent = NodeAgent {
            inner: Arc::new(Inner {
                config,
                shards: Mutex::new(shards),
                lease: Mutex::new(None),
                grants,
                asks_for_a_lease: tokio::sync::Mutex::new(()),
                control: Mutex::new(None),
                told: tokio::sync::Mutex::new(0),
                roles: std::sync::Mutex::new(BTreeMap::new()),
                followed: std::sync::Mutex::new(None),
                stats: AgentStats::default(),
                flush_notify: Arc::new(Notify::new()),
                unhandled: Mutex::new(BTreeSet::new()),
                unranged: Mutex::new(BTreeSet::new()),
                closed: Mutex::new(BTreeMap::new()),
                plan_ports: Mutex::new(BTreeMap::new()),
                leaving: Mutex::default(),
                asks: Mutex::new(BTreeMap::new()),
                before_complete: Mutex::new(None),
                #[cfg(test)]
                before_install: Mutex::new(None),
                #[cfg(test)]
                at_points: Mutex::new(BTreeMap::new()),
                #[cfg(any(test, feature = "test-disk"))]
                disk: std::sync::OnceLock::new(),
            }),
        };
        agent.tell_through_reports();
        agent
    }

    /// Let the first write of a client to a log that took the shard over tell the
    /// plane with a report of the shard (`WalWriter::hold_for_the_plane`).
    fn tell_through_reports(&self) {
        let agent = Arc::downgrade(&self.inner);
        self.inner.grants.tell_with(Arc::new(move |shard_id| {
            let agent = agent.clone();
            Box::pin(async move {
                let inner = agent.upgrade().ok_or("the node agent has stopped")?;
                NodeAgent { inner }.report_shard(&shard_id).await.map(drop)
            })
        }));
    }

    /// The notifier configured shards should wake after a flush
    /// (`NodeServiceImpl::with_flush_notify`).
    pub fn flush_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.inner.flush_notify)
    }

    pub fn stats(&self) -> &AgentStats {
        &self.inner.stats
    }

    pub fn node_id(&self) -> &str {
        &self.inner.config.node_id
    }

    /// Install a hook awaited right before each COPY_REPLICA completion.
    pub fn set_before_complete(&self, hook: Option<Hook>) {
        *self.inner.before_complete.lock().expect("hook lock") = hook;
    }

    /// The current lease, when registered.
    pub fn lease(&self) -> Option<NodeLease> {
        self.inner.lease.lock().expect("lease lock").clone()
    }

    /// The listener address of a served shard.
    pub fn shard_addr(&self, shard_id: &str) -> Option<String> {
        self.shards().get(shard_id).map(|shard| shard.addr.clone())
    }

    /// The durable record of a placed shard.
    pub fn placed(&self, shard_id: &str) -> Option<PlacedShard> {
        self.shards()
            .get(shard_id)
            .and_then(|shard| shard.placed.clone())
    }

    /// Served shard ids.
    pub fn shard_ids(&self) -> Vec<String> {
        self.shards().keys().cloned().collect()
    }

    /// Stop the listeners and signal lanes of placed shards (the
    /// configured shards' servers belong to the binary). Accepted
    /// connections are left to finish their calls, as the configured
    /// shards' are; only a removal closes them.
    pub fn stop(&self) {
        for shard in self.shards().values_mut() {
            let tasks = [
                shard.server.take(),
                shard.signal_lane.take(),
                shard.restoration.take(),
            ];
            for task in tasks.into_iter().flatten() {
                task.abort();
            }
        }
    }

    /// The shards the worker placed here, for the last flush of the process.
    pub fn placed_nodes(&self) -> Vec<NodeServiceImpl> {
        self.shards()
            .values()
            .filter(|shard| shard.placed.is_some())
            .map(|shard| shard.node.clone())
            .collect()
    }

    fn shards(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, ServedShard>> {
        self.inner.shards.lock().expect("shards lock")
    }

    /// A served shard's handles, taken out of the shards lock.
    fn served(&self, shard_id: &str) -> Option<ServedShard> {
        self.shards().get(shard_id).map(ServedShard::snapshot)
    }

    /// This agent's root under the data directory ([`collection_root`]).
    fn root(&self) -> Result<PathBuf, String> {
        collection_root(&self.inner.config.data_dir, &self.inner.config.collection)
    }

    fn shard_dir(&self, shard_id: &str) -> Result<PathBuf, String> {
        check_path_component("shard id", shard_id)?;
        Ok(self.root()?.join(state::SHARDS_DIR).join(shard_id))
    }

    fn split_dir(&self, shard_id: &str) -> Result<PathBuf, String> {
        let config = &self.inner.config;
        state::split_dir(&config.data_dir, &config.collection, shard_id)
    }

    /// Await the test hook installed before an image is laid in, if any.
    #[cfg(test)]
    pub(super) async fn before_install(&self) {
        let hook = self.inner.before_install.lock().expect("hook lock").clone();
        if let Some(hook) = hook {
            hook().await;
        }
    }

    #[cfg(test)]
    pub(super) fn set_before_install(&self, hook: Option<Hook>) {
        *self.inner.before_install.lock().expect("hook lock") = hook;
    }

    /// Await, once, the test hook set at `point`, if any.
    #[cfg(test)]
    pub(super) async fn at_point(&self, point: TestPoint) {
        let hook = self
            .inner
            .at_points
            .lock()
            .expect("hook lock")
            .remove(&point);
        if let Some(hook) = hook {
            hook().await;
        }
    }

    #[cfg(test)]
    pub(super) fn set_at_point(&self, point: TestPoint, hook: Hook) {
        self.inner
            .at_points
            .lock()
            .expect("hook lock")
            .insert(point, hook);
    }

    /// Await the test hook installed before completions, if any.
    async fn before_complete(&self) {
        let hook = self
            .inner
            .before_complete
            .lock()
            .expect("hook lock")
            .clone();
        if let Some(hook) = hook {
            hook().await;
        }
    }

    /// Change a placed shard's durable record and write it.
    fn update_placed(
        &self,
        shard_id: &str,
        update: impl FnOnce(&mut PlacedShard),
    ) -> Result<PlacedShard, String> {
        let mut shards = self.shards();
        let shard = shards
            .get_mut(shard_id)
            .ok_or_else(|| format!("shard {shard_id:?} is not served here"))?;
        let placed = shard
            .placed
            .as_mut()
            .ok_or_else(|| format!("shard {shard_id:?} is configured, not placed"))?;
        update(placed);
        placed.write(&self.shard_dir(shard_id)?)?;
        Ok(placed.clone())
    }
}

/// A configured shard a split retired stays retired across a restart:
/// its rows live in its children now, and a report of it would
/// re-register a range the children already tile.
fn retired_by_split(config: &NodeAgentConfig, shard_id: &str) -> bool {
    let reason = match state::retired_fence(&config.data_dir, &config.collection, shard_id) {
        Ok(None) => return false,
        Ok(Some(reason)) => reason,
        Err(error) => error,
    };
    eprintln!(
        "node {:?}: {reason}; not served or reported (remove it from the configuration and \
         delete the marker to forget it)",
        config.node_id
    );
    let ended = split::end_split_of_retired(&config.data_dir, &config.collection, shard_id);
    if let Err(error) = ended {
        eprintln!("node {:?}: {error}", config.node_id);
    }
    true
}
