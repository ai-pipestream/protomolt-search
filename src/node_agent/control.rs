//! What the agent asks of the control plane: the lease and the plan. And the
//! state of a shard as the plane is to hear it.

use std::sync::atomic::Ordering;

use tonic::transport::Channel;
use tonic::{Code, Request};

use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::node_service_server::NodeService;
use crate::pb::{
    ClusterPlan, GetClusterPlanRequest, HealthRequest, HealthResponse, LogPosition, NodeCapacity,
    NodeLease, RegisterNodeRequest, RenewNodeLeaseRequest, ShardReplicaRole, ShardReplicaState,
};

use super::host::{filesystem_bytes, fingerprint_string, memory_bytes, rows_of, shard_bytes};
use super::{NodeAgent, PlacedShard, ServedShard};

impl NodeAgent {
    pub(super) async fn control(&self) -> Result<ClusterControlClient<Channel>, String> {
        if let Some(client) = self.inner.control.lock().expect("control lock").as_ref() {
            return Ok(client.clone());
        }
        let addr = crate::config::normalize_addr(self.inner.config.control_addr.clone());
        let endpoint =
            tonic::transport::Endpoint::from_shared(crate::security::process_secure_url(&addr))
                .map_err(|e| format!("control address {addr}: {e}"))?
                .tcp_nodelay(true);
        let endpoint = crate::http2::calling(endpoint, self.inner.config.keepalive);
        let endpoint = crate::security::secure_endpoint(endpoint)?;
        let client = ClusterControlClient::new(endpoint.connect_lazy())
            .max_decoding_message_size(crate::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(crate::MAX_MESSAGE_BYTES);
        *self.inner.control.lock().expect("control lock") = Some(client.clone());
        Ok(client)
    }

    /// How long a call to another node or to the plane may go unanswered
    /// ([`crate::http2::Keepalive`]).
    pub(super) fn keepalive(&self) -> crate::http2::Keepalive {
        self.inner.config.keepalive
    }

    /// The bytes of the disk that the node's shards are on, and those in use.
    fn disk(&self) -> (u64, u64) {
        #[cfg(any(test, feature = "test-disk"))]
        if let Some(disk) = self.inner.disk.get() {
            return *disk;
        }
        filesystem_bytes(&self.inner.config.data_dir)
    }

    /// Report `disk_bytes` with `used_disk_bytes` of them in use from now on, in
    /// place of the filesystem's numbers: test nodes share one disk that others
    /// write to, so the plane's choice of target would follow those writes. Only
    /// the first call counts.
    #[cfg(any(test, feature = "test-disk"))]
    pub fn report_disk(&self, disk_bytes: u64, used_disk_bytes: u64) {
        let _ = self.inner.disk.set((disk_bytes, used_disk_bytes));
    }

    /// Disk, memory, and thread capacity for the register/renew calls.
    pub fn capacity(&self) -> NodeCapacity {
        let (disk_bytes, used_disk_bytes) = self.disk();
        let search_threads = if self.inner.config.scan_parallel == 0 {
            std::thread::available_parallelism()
                .map(|n| (n.get() / 2).max(1))
                .unwrap_or(1)
        } else {
            self.inner.config.scan_parallel
        } as u32;
        let rate = crate::node::scan_rate();
        NodeCapacity {
            disk_bytes,
            used_disk_bytes,
            memory_bytes: memory_bytes(),
            search_threads,
            failure_domain: self.inner.config.failure_domain.clone(),
            // The process-wide window's rate:
            // zero is unknown. A server process: the device residency is
            // declared by the phone transport, which does not register
            // through this agent.
            scan_bytes_per_second: rate.bytes_per_second,
            scan_rate_observed_unix_ms: rate.observed_unix_ms,
            scan_rate_samples: rate.samples,
            scan_rate_window_ms: rate.window_ms,
            residency: crate::pb::NodeResidency::Server as i32,
        }
    }

    /// `RegisterNode`: a fresh lease for this node at its address.
    pub async fn register(&self) -> Result<NodeLease, String> {
        let mut control = self.control().await?;
        let lease = control
            .register_node(RegisterNodeRequest {
                node_id: self.inner.config.node_id.clone(),
                addr: self.inner.config.node_addr.clone(),
                capacity: Some(self.capacity()),
                lease_ms: self.inner.config.lease_ms,
                collection: self.inner.config.collection.clone(),
            })
            .await
            .map_err(|e| format!("register node {:?}: {e}", self.inner.config.node_id))?
            .into_inner();
        let lease = with_length(lease)?;
        *self.inner.lease.lock().expect("lease lock") = Some(lease.clone());
        self.inner
            .stats
            .registrations
            .fetch_add(1, Ordering::Relaxed);
        Ok(lease)
    }

    /// `RenewNodeLease`; a lease the plane no longer holds re-registers.
    pub async fn renew(&self) -> Result<NodeLease, String> {
        let Some(lease) = self.lease() else {
            return self.register().await;
        };
        let mut control = self.control().await?;
        let request = RenewNodeLeaseRequest {
            node_id: self.inner.config.node_id.clone(),
            lease_token: lease.lease_token,
            capacity: Some(self.capacity()),
            lease_ms: self.inner.config.lease_ms,
            collection: self.inner.config.collection.clone(),
        };
        match control.renew_node_lease(request).await {
            Ok(renewed) => {
                let renewed = with_length(renewed.into_inner())?;
                *self.inner.lease.lock().expect("lease lock") = Some(renewed.clone());
                self.inner.stats.renewals.fetch_add(1, Ordering::Relaxed);
                Ok(renewed)
            }
            Err(status) if matches!(status.code(), Code::NotFound | Code::FailedPrecondition) => {
                eprintln!(
                    "node {:?}: lease not renewable ({}); registering again",
                    self.inner.config.node_id,
                    status.message()
                );
                self.register().await
            }
            Err(status) => Err(format!(
                "renew lease of node {:?}: {status}",
                self.inner.config.node_id
            )),
        }
    }

    pub(super) async fn lease_token(&self) -> Result<u64, String> {
        match self.lease() {
            Some(lease) => Ok(lease.lease_token),
            None => self.register().await.map(|lease| lease.lease_token),
        }
    }

    /// `GetClusterPlan` for this agent's collection.
    pub async fn plan(&self) -> Result<ClusterPlan, String> {
        let mut control = self.control().await?;
        let request = GetClusterPlanRequest {
            collection: self.inner.config.collection.clone(),
        };
        let plan = control.get_cluster_plan(request);
        let plan = crate::http2::within(self.keepalive(), "get cluster plan", plan)
            .await?
            .into_inner();
        self.remember_plan_ports(&plan);
        Ok(plan)
    }

    /// The hash range a served shard reports: the configuration's, else
    /// the plane's record of that shard on any node, else the published
    /// route whose primary or replica address is this listener.
    fn hash_range_of(shard: &ServedShard, plan: &ClusterPlan) -> Option<(u64, u64)> {
        if let Some(range) = shard.hash_range {
            return Some(range);
        }
        if let Some(record) = plan
            .replicas
            .iter()
            .find(|record| record.shard_id == shard.shard_id)
        {
            return Some((record.hash_lo, record.hash_hi));
        }
        plan.topology
            .iter()
            .find(|route| route.addr == shard.addr || route.replica == shard.addr)
            .map(|route| (route.hash_lo, route.hash_hi))
    }

    /// The state one served shard reports, from the node's own health.
    pub(super) async fn replica_state(
        &self,
        shard: &ServedShard,
        plan: &ClusterPlan,
    ) -> Result<Option<ShardReplicaState>, String> {
        let Some((hash_lo, hash_hi)) = Self::hash_range_of(shard, plan) else {
            self.log_unranged(shard);
            return Ok(None);
        };
        let health = NodeService::health(&shard.node, Request::new(HealthRequest {}))
            .await
            .map_err(|e| format!("health of shard {:?}: {e}", shard.shard_id))?
            .into_inner();
        let node_id = &self.inner.config.node_id;
        let record = plan
            .replicas
            .iter()
            .find(|record| record.shard_id == shard.shard_id && &record.node_id == node_id);
        // The plane owns roles: a shard it has a record of reports the
        // role that record holds (a promotion or demotion happened
        // there); one it has never seen is a primary if configured, a
        // replica if placed.
        let role = match record {
            Some(record) => record.role,
            None if shard.placed.is_some() => ShardReplicaRole::Replica as i32,
            None => ShardReplicaRole::Primary as i32,
        };
        // The plane has a record of a child once it took the split, whatever
        // this node has written down since.
        let is_taken = |placed: &PlacedShard| {
            placed.split_action != 0
                && record.is_some_and(|record| record.slot_offset == placed.slot_offset)
        };
        let (generation, ready) = match &shard.placed {
            Some(placed) => {
                let is_primary = role == ShardReplicaRole::Primary as i32;
                let generation = placed.reported_generation(is_primary);
                (generation, placed.ready || is_taken(placed))
            }
            None => (health.wal_generation, true),
        };
        let log_position = log_position_of(role, &health, shard.placed.as_ref());
        let index_path = shard.node.config().index_path.clone();
        Ok(Some(ShardReplicaState {
            shard_id: shard.shard_id.clone(),
            node_id: node_id.clone(),
            addr: shard.addr.clone(),
            generation,
            hash_lo,
            hash_hi,
            slot_offset: health.slot_offset,
            slot_limit: health.slot_limit,
            rows: rows_of(&health),
            bytes: index_path.as_deref().map_or(0, shard_bytes),
            role,
            ready: ready && !health.bm25_building,
            scoring_fingerprint: health.scoring_fingerprint.clone(),
            analysis_fingerprint: fingerprint_string(&shard.node.named_analyzers()),
            immutable_segments: shard.node.immutable_segments(),
            tombstones: health.deleted_docs,
            collection: self.inner.config.collection.clone(),
            log_position,
            closed: String::new(),
            closed_for: self.closed_for(shard),
            asks_to_close_for: shard
                .placed
                .as_ref()
                .map_or(0, |placed| placed.asks_to_close_for),
            removed: false,
            given_up: false,
            configured: shard.placed.is_none(),
        }))
    }

    fn log_unranged(&self, shard: &ServedShard) {
        let first = self
            .inner
            .unranged
            .lock()
            .expect("unranged lock")
            .insert(shard.shard_id.clone());
        if first {
            eprintln!(
                "node {:?}: shard {:?} at {} has no hash range in its configuration, the plane's \
                 records, or the published topology; not reported until one names it",
                self.inner.config.node_id, shard.shard_id, shard.addr
            );
        }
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

/// How far the copy's log reaches. A primary states its own log tip; a
/// placed replica the primary position its catch-up has applied through. A
/// configured copy the plane made a replica follows no primary yet, so it
/// states none, and neither does a copy that has led since its image: it can
/// lack rows that came after its cursor, so that cursor says nothing of what
/// it has, until another image replaces its rows (`PlacedShard::leads`).
pub(super) fn log_position_of(
    role: i32,
    health: &HealthResponse,
    placed: Option<&PlacedShard>,
) -> Option<LogPosition> {
    if role == ShardReplicaRole::Primary as i32 {
        return health.wal_clocked.then(|| LogPosition {
            wal_generation: health.wal_generation,
            clock: health.wal_high_watermark,
            log_id: health.wal_log_id.clone(),
            made_from: health.wal_made_from.clone(),
            earlier: health.wal_earlier_logs.clone(),
            took_in: health.wal_took_in.clone(),
        });
    }
    let known = |placed: &&PlacedShard| !placed.cursor_log.is_empty() && !placed.leads;
    placed.filter(known).map(|placed| LogPosition {
        wal_generation: placed.cursor_generation,
        clock: placed.cursor_clock,
        log_id: placed.cursor_log.clone(),
        made_from: placed.cursor_log_made_from.clone().map(Into::into),
        earlier: (placed.cursor_log_earlier.iter())
            .map(|it| crate::pb::LogEnd {
                log_id: it.log_id.clone(),
                end_clock: it.end_clock,
            })
            .collect(),
        // A copy that follows names no other log: it goes on in its primary's.
        took_in: Vec::new(),
    })
}
