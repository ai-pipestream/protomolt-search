//! Cluster health handler: shard probes and the clustered vector backend.

use super::*;
use crate::pb::HealthStatus;

/// Probe one node, reporting an unreachable node as an outcome.
async fn probe_shard(
    client: Result<crate::link::NodeLink, Status>,
    shard: u32,
    addr: String,
    is_replica: bool,
) -> ShardHealth {
    let outcome = match client {
        Ok(mut client) => {
            match tokio::time::timeout(Duration::from_secs(2), client.health(HealthRequest {}))
                .await
            {
                Ok(reply) => reply.map(|r| r.into_inner()),
                Err(_) => Err(Status::deadline_exceeded("health probe timed out")),
            }
        }
        Err(e) => Err(e),
    };
    match outcome {
        Ok(health) => ShardHealth {
            shard,
            addr,
            is_replica,
            reachable: true,
            error: String::new(),
            health: Some(health),
            status: HealthStatus::Ok as i32,
            standing_issue: 0,
        },
        Err(e) => ShardHealth {
            shard,
            addr,
            is_replica,
            reachable: false,
            error: e.message().to_string(),
            health: None,
            status: HealthStatus::Critical as i32,
            standing_issue: 0,
        },
    }
}

/// The fleet's status from its targets': a shard none of whose targets
/// answers is CRITICAL; a shard with a target that does not answer, or with
/// a query issue standing against it, is WARN, because its queries are
/// still answered.
pub(crate) fn fleet_status(targets: &[ShardHealth]) -> HealthStatus {
    let mut shards: std::collections::BTreeMap<u32, (bool, bool)> = Default::default();
    for target in targets {
        let (answers, clean) = shards.entry(target.shard).or_insert((false, true));
        *answers |= target.reachable;
        *clean &= target.status == HealthStatus::Ok as i32;
    }
    let mut fleet = HealthStatus::Ok;
    for (answers, clean) in shards.into_values() {
        if !answers {
            return HealthStatus::Critical;
        }
        if !clean {
            fleet = HealthStatus::Warn;
        }
    }
    fleet
}

impl CoordinatorServiceImpl {
    pub(in crate::coordinator) async fn rpc_cluster_health(
        &self,
        _request: Request<ClusterHealthRequest>,
    ) -> Result<Response<ClusterHealthResponse>, Status> {
        crate::metrics::timed(Route::ClusterHealth, _request, |_request| async move {
            self.admit(&_request.get_ref().collection)?;
            if let Some(snapshot) = self.request_snapshot() {
                return Box::pin(SearchService::cluster_health(
                    &snapshot,
                    crate::metrics::nested(Request::new(ClusterHealthRequest {
                        collection: String::new(),
                    })),
                ))
                .await;
            }
            let mut targets = self.probe_cluster_targets().await?;
            self.grade_targets(&mut targets);
            let provider_mismatch = provider_mismatch_of(&targets);
            let clustered_vector = self.clustered_vector_health().await;
            Ok(Response::new(ClusterHealthResponse {
                collections: Vec::new(),
                status: fleet_status(&targets) as i32,
                targets,
                clustered_vector,
                provider_mismatch,
                topology_generation: self.topology_generation,
            }))
        })
        .await
    }

    pub(in crate::coordinator) async fn rpc_health_summary(
        &self,
        request: Request<crate::pb::HealthSummaryRequest>,
    ) -> Result<Response<crate::pb::HealthSummaryResponse>, Status> {
        crate::metrics::timed(Route::HealthSummary, request, |request| async move {
            self.admit(&request.get_ref().collection)?;
            if let Some(snapshot) = self.request_snapshot() {
                return Box::pin(SearchService::health_summary(
                    &snapshot,
                    crate::metrics::nested(Request::new(crate::pb::HealthSummaryRequest {
                        collection: String::new(),
                    })),
                ))
                .await;
            }
            if self.scoped_vector_scan() {
                let live_docs = self.scoped_visible_live_docs().await?;
                let shards = (!self.node_addrs.is_empty())
                    .then_some(crate::pb::ShardSummary {
                        shard: 0,
                        replica: false,
                        reachable: true,
                        live_docs,
                        deleted_docs: 0,
                        ingest_active: false,
                    })
                    .into_iter()
                    .collect();
                return Ok(Response::new(crate::pb::HealthSummaryResponse {
                    shards,
                    topology_generation: self.topology_generation,
                    provider_mismatch: false,
                    collections: Vec::new(),
                    collection: self.collection.clone(),
                }));
            }
            let mut targets = self.probe_cluster_targets().await?;
            self.grade_targets(&mut targets);
            let provider_mismatch = !provider_mismatch_of(&targets).is_empty();
            let shards = targets
                .iter()
                .map(|t| crate::pb::ShardSummary {
                    shard: t.shard,
                    replica: t.is_replica,
                    reachable: t.reachable,
                    live_docs: t.health.as_ref().map_or(0, |h| h.live_docs),
                    deleted_docs: t.health.as_ref().map_or(0, |h| h.deleted_docs),
                    ingest_active: t.health.as_ref().is_some_and(|h| h.ingest_active),
                })
                .collect();
            Ok(Response::new(crate::pb::HealthSummaryResponse {
                shards,
                topology_generation: self.topology_generation,
                provider_mismatch,
                collections: Vec::new(),
                collection: self.collection.clone(),
            }))
        })
        .await
    }

    pub(in crate::coordinator) async fn rpc_list_collections(
        &self,
        request: Request<crate::pb::ListCollectionsRequest>,
    ) -> Result<Response<crate::pb::ListCollectionsResponse>, Status> {
        crate::metrics::timed(Route::ListCollections, request, |request| async move {
            if let Some(snapshot) = self.request_snapshot() {
                return Box::pin(SearchService::list_collections(
                    &snapshot,
                    crate::metrics::nested(request),
                ))
                .await;
            }
            let summary = self.collection_summary().await?;
            Ok(Response::new(crate::pb::ListCollectionsResponse {
                collections: vec![summary],
            }))
        })
        .await
    }

    pub(crate) async fn collection_summary(&self) -> Result<crate::pb::CollectionSummary, Status> {
        if let Some(snapshot) = self.request_snapshot() {
            return Box::pin(snapshot.collection_summary()).await;
        }
        if self.scoped_vector_scan() {
            let live_docs = self.scoped_visible_live_docs().await?;
            return Ok(crate::pb::CollectionSummary {
                name: self.collection.clone(),
                shards: u32::from(!self.node_addrs.is_empty()),
                live_docs,
            });
        }
        let mut targets = self.probe_cluster_targets().await?;
        self.grade_targets(&mut targets);
        let primaries: Vec<&ShardHealth> = targets.iter().filter(|t| !t.is_replica).collect();
        let live_docs = primaries
            .iter()
            .filter_map(|t| t.health.as_ref().map(|h| h.live_docs))
            .sum();
        Ok(crate::pb::CollectionSummary {
            name: self.collection.clone(),
            shards: primaries.len() as u32,
            live_docs,
        })
    }

    /// Visible live-document count across all primary shards under the attached
    /// document visibility grant, verifying each shard's visibility echo,
    /// incarnation claim, and column presence before summing.
    async fn scoped_visible_live_docs(&self) -> Result<u64, Status> {
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut visibility_known = vec![false; scope.column_count()];
        let mut tasks = tokio::task::JoinSet::new();
        for addr in &self.node_addrs {
            let mut client = self.node_client(addr)?;
            let request = TermStatsRequest {
                version_only: false,
                visibility: self.document_visibility.clone(),
                terms: Vec::new(),
                fields: Vec::new(),
                ..Default::default()
            };
            tasks.spawn(async move {
                match tokio::time::timeout(Duration::from_secs(2), client.term_stats(request)).await
                {
                    Ok(reply) => reply.map(Response::into_inner),
                    Err(_) => Err(Status::deadline_exceeded("summary stats probe timed out")),
                }
            });
        }
        let mut live_docs = 0u64;
        while let Some(joined) = tasks.join_next().await {
            let resp = joined
                .map_err(|err| Status::internal(format!("summary stats task failed: {err}")))??;
            scope.validate_response(&resp)?;
            crate::visibility::validate_stats_mode(false, &resp)?;
            StatsClaim::required(resp.stats_epoch, &resp.stats_incarnation)?;
            for (known, present) in visibility_known
                .iter_mut()
                .zip(&resp.visibility_columns_known)
            {
                *known |= present;
            }
            live_docs = live_docs.saturating_add(resp.doc_count);
        }
        if !self.node_addrs.is_empty() {
            self.check_visibility_columns(&visibility_known)?;
        }
        Ok(live_docs)
    }

    /// Tell the record of query issues which primaries answered this probe,
    /// then grade each target: a primary a query issue still stands against
    /// is WARN until it has answered both a probe and a query since.
    fn grade_targets(&self, targets: &mut [ShardHealth]) {
        for target in targets.iter().filter(|t| t.reachable && !t.is_replica) {
            self.health.probe_ok(&target.addr);
        }
        for target in targets.iter_mut().filter(|t| !t.is_replica) {
            let Some(standing) = self.health.standing(&target.addr) else {
                continue;
            };
            target.standing_issue = standing as i32;
            if target.reachable {
                target.status = HealthStatus::Warn as i32;
            }
        }
    }

    /// Probe every primary, then every configured replica. Unreachable
    /// is a reported outcome, never an error; a 2s probe timeout keeps
    /// one filtered port from stalling the whole report.
    async fn probe_cluster_targets(&self) -> Result<Vec<ShardHealth>, Status> {
        let mut probes: Vec<(u32, String, bool)> = Vec::new();
        for (shard, addr) in self.node_addrs.iter().enumerate() {
            probes.push((shard as u32, addr.clone(), false));
        }
        for (shard, replica) in self.replica_addrs.iter().enumerate() {
            if let Some(addr) = replica {
                probes.push((shard as u32, addr.clone(), true));
            }
        }
        let mut tasks = Vec::with_capacity(probes.len());
        for (shard, addr, is_replica) in probes {
            let client = self.node_client(&addr);
            tasks.push(tokio::spawn(probe_shard(client, shard, addr, is_replica)));
        }
        let mut targets = Vec::with_capacity(tasks.len());
        for task in tasks {
            match task.await {
                Ok(target) => targets.push(target),
                Err(e) => return Err(Status::internal(format!("health probe task failed: {e}"))),
            }
        }
        // A reachable node that serves another collection is a
        // misconfiguration, named here rather than counted here.
        for target in &mut targets {
            if let Some(health) = &target.health {
                if health.collection != self.collection {
                    target.error = format!(
                        "node serves collection {:?}, but this coordinator is {:?}",
                        health.collection, self.collection
                    );
                }
            }
        }
        Ok(targets)
    }

    /// The clustered vector backend's health, when one is configured.
    #[cfg(feature = "net")]
    async fn clustered_vector_health(&self) -> Option<ClusteredVectorHealth> {
        let backend = self.clustered_vectors.as_ref()?;
        Some(match backend.health().await {
            Ok(health) => {
                // The score-space identity a quality profile binds to;
                // a servable cluster that cannot state it reports that
                // as its error rather than an empty fingerprint.
                let (scoring_fingerprint, dimensions, error) = if health.servable {
                    match backend.quality_identity().await {
                        Ok(identity) => (
                            identity.scoring_fingerprint,
                            identity.dimensions,
                            health.error,
                        ),
                        Err(status) => (String::new(), 0, status.message().to_string()),
                    }
                } else {
                    (String::new(), 0, health.error)
                };
                ClusteredVectorHealth {
                    backend_kind: "clustered-turbovec".to_string(),
                    transport: backend.transport_name().to_string(),
                    reachable: true,
                    servable: health.servable,
                    error,
                    rows: health.rows,
                    topology_generation: health.topology_generation,
                    scoring_fingerprint,
                    dimensions,
                }
            }
            Err(status) => ClusteredVectorHealth {
                backend_kind: "clustered-turbovec".to_string(),
                transport: backend.transport_name().to_string(),
                reachable: false,
                servable: false,
                error: status.to_string(),
                rows: 0,
                topology_generation: 0,
                scoring_fingerprint: String::new(),
                dimensions: 0,
            },
        })
    }

    #[cfg(not(feature = "net"))]
    async fn clustered_vector_health(&self) -> Option<ClusteredVectorHealth> {
        None
    }
}
