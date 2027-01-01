//! What the agent asks of the control plane beside its lease: the plan. And the
//! state of a shard as the plane is to hear it.

use crate::http2::Channel;

use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::{
    ClusterPlan, GetClusterPlanRequest, HealthResponse, LogPosition, NodeCapacity,
    ShardReplicaRole, ShardReplicaState,
};

use super::host::{filesystem_bytes, fingerprint_string, memory_bytes, shard_bytes};
use super::leading::is_forced;
use super::place::{end_of_its_log, health_here, PastCursor};
use super::{NodeAgent, PlacedShard, ServedShard};
use crate::slot_range::rows_of;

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
        let endpoint = crate::security::secure_endpoint(endpoint)?;
        let channel = crate::http2::watching(endpoint, self.inner.config.keepalive.timeout);
        let client = ClusterControlClient::new(channel)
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
        self.name_by_its_log(shard, plan)?;
        // From this report on the plane can give the shard to another node.
        shard.node.go_by_grants(&shard.shard_id, &self.inner.grants);
        let (later, health) = &self.with_its_health(shard).await?;
        let shard = later.as_ref().unwrap_or(shard);
        let node_id = &self.inner.config.node_id;
        let record = plan
            .replicas
            .iter()
            .find(|record| record.shard_id == shard.shard_id && &record.node_id == node_id);
        if self.close_if_begun_anew(shard, plan, health)? {
            return Ok(record.map(|record| self.without_its_rows(shard, record)));
        }
        // The plane owns roles: a shard it has a record of reports the
        // role that record holds (a promotion or demotion happened
        // there); one it has never seen is a primary if configured, a
        // replica if placed.
        let role = match record {
            Some(record) => record.role,
            None if shard.placed.is_some() => ShardReplicaRole::Replica as i32,
            None => ShardReplicaRole::Primary as i32,
        };
        let (generation, mut ready) = generation_and_ready(shard, role, record, health);
        let placed = shard.placed.as_ref().map(|it| it.as_stated(health));
        let placed = placed.as_ref();
        ready |= placed.is_some_and(|it| is_forced(it, node_id, plan));
        let log_position = log_position_of(role, health, placed);
        let past = placed.map_or(PastCursor::default(), |placed| placed.past_cursor(health));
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
            rows: rows_of(health),
            bytes: index_path.as_deref().map_or(0, shard_bytes),
            role,
            ready: ready && !health.bm25_building,
            scoring_fingerprint: health.scoring_fingerprint.clone(),
            analysis_fingerprint: fingerprint_string(&shard.node.named_analyzers()),
            immutable_segments: shard.node.immutable_segments(),
            tombstones: health.deleted_docs,
            collection: self.inner.config.collection.clone(),
            log_position,
            first_log_id: first_log_id_of(shard, health),
            closed: String::new(),
            closed_for: self.closed_for(shard),
            asks_to_close_for: placed.map_or(0, |placed| placed.asks_to_close_for),
            removed: false,
            given_up: false,
            configured: shard.placed.is_none(),
            rows_past_position: past.whole_rows,
            parts_past_position: past.parts,
            keeps_its_rows: role == ShardReplicaRole::Replica as i32
                && placed.is_some_and(|it| it.is_kept(health)),
        }))
    }

    /// The health of `shard`, and the shard as it was then if that is another than `shard`:
    /// the agent can lay an image in between the two, and then the record of `shard` says
    /// nothing of the log that the health is of.
    async fn with_its_health(
        &self,
        shard: &ServedShard,
    ) -> Result<(Option<ServedShard>, HealthResponse), String> {
        let mut later: Option<ServedShard> = None;
        loop {
            let seen = later.as_ref().unwrap_or(shard);
            let health = health_here(&seen.shard_id, &seen.node).await?;
            let placed = seen.placed.as_ref();
            let is_put_back = placed.is_some_and(|it| it.was_put_back(&health));
            match self.served(&seen.shard_id) {
                Some(now) if is_put_back && now.placed != seen.placed => later = Some(now),
                _ => return Ok((later, health)),
            }
        }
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

/// Which shard the copy is one of. Before its first image it is one of none, and without a
/// log nobody can say.
fn first_log_id_of(shard: &ServedShard, health: &HealthResponse) -> Option<String> {
    let waits = shard.placed.as_ref().is_some_and(|it| !it.installed);
    let is_known = !waits && !health.wal_log_id.is_empty();
    is_known.then(|| health.wal_first_log_id.clone())
}

/// How far the copy's log reaches. A primary states its own log tip; a
/// placed replica the primary position its catch-up has applied through. A
/// configured copy the plane made a replica follows no primary yet, so it
/// states none. A copy that has led since its image (`PlacedShard::leads`)
/// states its own log tip as a primary does: its cursor says nothing of what
/// it has, but its log has every record it took, and names the logs it read
/// before, so the plane can see whether the new primary has all of them.
///
/// A copy the plane has made the primary, which does not lead yet, goes on stating
/// where it stands in the log it followed until its own log names that log up to
/// there (`report_before_leading`). Its own log says nothing yet of what it has,
/// and a report of it then would leave the plane no proof of the takeover.
pub(super) fn log_position_of(
    role: i32,
    health: &HealthResponse,
    placed: Option<&PlacedShard>,
) -> Option<LogPosition> {
    let led = placed.is_some_and(|placed| placed.leads);
    let not_named_yet = placed.filter(|placed| {
        !placed.leads && !placed.cursor_log.is_empty() && !placed.was_put_back(health)
    });
    let not_named_yet = not_named_yet.filter(|placed| {
        let mut took_in = health.wal_took_in.iter();
        !took_in.any(|log| log.log_id == placed.cursor_log && log.end_clock >= placed.cursor_clock)
    });
    if let Some(placed) = not_named_yet {
        return Some(placed.cursor());
    }
    if role == ShardReplicaRole::Primary as i32 || led {
        return health.wal_clocked.then(|| end_of_its_log(health));
    }
    let known = |placed: &&PlacedShard| {
        !placed.cursor_log.is_empty() && !placed.leads && !placed.was_put_back(health)
    };
    placed.filter(known).map(PlacedShard::cursor)
}

/// The generation and readiness that a served shard reports. A placed copy that keeps
/// rows the plane's image would replace is not ready. The plane has a record of a child
/// once it took the split, whatever this node has written down since.
fn generation_and_ready(
    shard: &ServedShard,
    role: i32,
    record: Option<&ShardReplicaState>,
    health: &crate::pb::HealthResponse,
) -> (u64, bool) {
    let Some(placed) = &shard.placed else {
        return (health.wal_generation, true);
    };
    let is_taken = placed.split_action != 0
        && record.is_some_and(|record| record.slot_offset == placed.slot_offset);
    let generation = placed.reported_generation(role == ShardReplicaRole::Primary as i32);
    // An operator can have had such a copy lead. Its rows are the shard's then.
    let keeps = role == ShardReplicaRole::Replica as i32 && placed.is_kept(health);
    (generation, placed.ready && !keeps || is_taken)
}
