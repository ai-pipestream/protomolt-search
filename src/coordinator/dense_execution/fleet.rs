//! Live filter selectivity and fleet-wide vector identity preflights.

use super::*;
use crate::coordinator::shard_asks::{by_deadline, FailedCopy};
use crate::coordinator::written_shards::write_failed;
use crate::pb::{QueryStage, ShardIdentity};
use crate::shard_name;

/// A shard's vector backend, with the primary's error when its replica
/// answered for it.
pub(super) type BackendAnswer = (crate::pb::GetVectorBackendResponse, Option<Status>);

pub(super) type BackendRead = tokio::task::JoinHandle<(Duration, Result<BackendAnswer, Status>)>;

fn backend_read_timed_out() -> Status {
    Status::deadline_exceeded("provider preflight exceeded the shard timeout")
}

/// Read shard `shard`'s vector backend from its primary, or from its
/// replica when the primary fails with an error a replica may answer for.
/// That error is noted in `failed`, for the clock the caller holds the two
/// copies to, while the replica is awaited.
async fn read_backend(
    (shard, failed): (usize, &FailedCopy),
    mut primary: crate::link::NodeLink,
    replica: Option<crate::link::NodeLink>,
) -> Result<BackendAnswer, Status> {
    let request = crate::pb::GetVectorBackendRequest {};
    let error = match primary.get_vector_backend(request).await {
        Ok(backend) => return Ok((backend.into_inner(), None)),
        Err(error) => error,
    };
    let asked = replica.filter(|_| crate::query_status::replica_may_answer(&error));
    let Some(mut replica) = asked else {
        return Err(error);
    };
    failed.primary(&error);
    match replica.get_vector_backend(request).await {
        Ok(backend) => Ok((backend.into_inner(), Some(error))),
        Err(replica_error) => Err(crate::query_status::both_failed(
            shard as u32,
            &error,
            &replica_error,
        )),
    }
}

/// Read the vector backend of a shard a write goes to, by its name. A node
/// that is another shard refuses the call, and one that does not confirm the
/// name is refused here: it would take a write meant for any shard.
async fn read_written_backend(
    shard: usize,
    addr: &str,
    mut primary: crate::link::NodeLink,
    meant: &ShardIdentity,
) -> Result<BackendAnswer, Status> {
    let request = shard_name::meant_for(meant, crate::pb::GetVectorBackendRequest {});
    let read = async {
        let backend = primary.get_vector_backend(request).await?.into_inner();
        shard_name::confirm(backend.shard.as_ref(), meant).map_err(Status::failed_precondition)?;
        Ok((backend, None))
    };
    read.await.map_err(|error| write_failed(shard, addr, error))
}

/// The provider state the shards read so far agree on.
#[derive(Default)]
struct FleetAgreement {
    identity: Option<FleetVectorIdentity>,
    /// The first configured shard and its address, named in a disagreement.
    first: Option<(usize, String)>,
}

impl FleetAgreement {
    /// Take one more shard's state, refused when it scores in another space.
    fn admit(&mut self, shard: usize, addr: &str, seen: FleetVectorIdentity) -> Result<(), Status> {
        let (Some(held), Some((first_shard, first_addr))) = (&mut self.identity, &self.first)
        else {
            self.identity = Some(seen);
            self.first = Some((shard, addr.to_string()));
            return Ok(());
        };
        if held.provider != seen.provider
            || held.scoring_fingerprint != seen.scoring_fingerprint
            || held.dimensions != seen.dimensions
        {
            return Err(Status::failed_precondition(format!(
                "provider preflight: shard {first_shard} ({first_addr}) scores \
                 under {}/{} dim {}, but shard {shard} ({addr}) under {}/{} dim {}; \
                 a fleet scores in one space, so nothing is searched until every \
                 shard serves the same provider state",
                held.provider,
                held.scoring_fingerprint,
                held.dimensions,
                seen.provider,
                seen.scoring_fingerprint,
                seen.dimensions
            )));
        }
        held.rows = held
            .rows
            .checked_add(seen.rows)
            .ok_or_else(|| Status::internal("provider preflight row count overflow"))?;
        Ok(())
    }
}

impl CoordinatorServiceImpl {
    pub(in crate::coordinator) async fn dense_filter_selectivity(
        &self,
        filters: Option<&RequestFilters>,
        rows: u64,
    ) -> Result<u32, Status> {
        let caller_filtered = filters.is_some_and(|f| !f.geo.is_empty() || f.tree.is_some());
        if !caller_filtered && self.document_visibility.is_none() {
            return Ok(crate::dense_policy::UNFILTERED_PPM);
        }
        // Both membership passes must describe the same physical read. A
        // standalone planner has no public Query envelope to pin them for it.
        if self.query_read_versions.is_none() {
            let (pinned, reads) = self.pin_read_versions().await?;
            let result = Box::pin(pinned.dense_filter_selectivity(filters, rows)).await;
            pinned.validate_read_versions(&reads).await?;
            return result;
        }
        let vectors = self
            .vector_membership_bitmaps(self.vector_field()?, self.embedding_model()?)
            .await?;
        let admitted = if caller_filtered {
            let documents = self
                .filter_membership_bitmaps(filters.expect("caller filter"))
                .await?;
            vectors.count_intersection(&documents)
        } else {
            vectors.count_ones()
        };
        Ok(crate::dense_policy::selectivity_ppm(admitted, rows))
    }

    /// The fleet's vector identity for a vector search. Every shard must be
    /// configured. A replica answers for a primary that fails, as it does
    /// in the search's own fan-out, unary or streamed.
    pub(crate) async fn search_vector_identity(&self) -> Result<FleetVectorIdentity, Status> {
        self.fleet_vector_identity(None).await
    }

    /// The fleet's vector identity for a routed write to `shards`, one per
    /// address. It lands on primaries: no replica is read, an unconfigured
    /// shard is skipped, and every primary must confirm that it is the shard
    /// named for it.
    pub(crate) async fn ingest_vector_identity(
        &self,
        shards: &[ShardIdentity],
    ) -> Result<FleetVectorIdentity, Status> {
        self.fleet_vector_identity(Some(shards)).await
    }

    /// Verify uniform vector provider kind, scoring fingerprint, and dimension
    /// across reachable shards, for a write to `written` or for a search. A
    /// search fails on an unconfigured shard, takes a replica's answer for a
    /// primary that fails on its own, and, if it accepts a partial answer,
    /// goes on without a shard that cannot be read.
    async fn fleet_vector_identity(
        &self,
        written: Option<&[ShardIdentity]>,
    ) -> Result<FleetVectorIdentity, Status> {
        let mut agreement = FleetAgreement::default();
        for (shard, task) in
            self.spawn_backend_reads(written, written.is_none(), self.request_deadline())?
        {
            let Some(backend) = self.backend_answer(shard, task).await? else {
                continue;
            };
            let addr = &self.node_addrs[shard];
            self.note_leaf_shards(shard, &backend)?;
            let Some(descriptor) = backend.descriptor else {
                if written.is_none() {
                    return Err(Status::failed_precondition(format!(
                        "provider preflight: shard {shard} ({addr}) has no vector backend \
                         configured"
                    )));
                }
                continue;
            };
            self.shard_vector_rows
                .lock()
                .expect("shard vector row cache poisoned")
                .insert(addr.clone(), backend.num_vectors);
            let seen = FleetVectorIdentity {
                provider: descriptor.backend_kind,
                scoring_fingerprint: descriptor.scoring_fingerprint,
                dimensions: descriptor.dim,
                rows: backend.num_vectors,
            };
            agreement.admit(shard, addr, seen)?;
        }
        Ok(agreement.identity.unwrap_or_default())
    }

    /// What a backend read brought, or `None` for a shard the request goes
    /// on without. A replica that answered is reported.
    pub(super) async fn backend_answer(
        &self,
        shard: usize,
        read: BackendRead,
    ) -> Result<Option<crate::pb::GetVectorBackendResponse>, Status> {
        let (elapsed, read) = read
            .await
            .map_err(|error| Status::internal(format!("provider preflight failed: {error}")))?;
        match read {
            Ok((backend, None)) => Ok(Some(backend)),
            Ok((backend, Some(primary_error))) => {
                self.shard_failed_over(shard, QueryStage::Admission, &primary_error);
                Ok(Some(backend))
            }
            Err(error) if self.lose_shard(shard, QueryStage::Admission, &error, elapsed) => {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// One backend read per shard the request still asks, each bounded by
    /// `deadline`: of the primaries named in `written`, or for a read where,
    /// with `replicas`, a replica answers for a primary that fails on its
    /// own.
    pub(super) fn spawn_backend_reads(
        &self,
        written: Option<&[ShardIdentity]>,
        replicas: bool,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Vec<(usize, BackendRead)>, Status> {
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        for (shard, addr) in self.node_addrs.iter().enumerate() {
            if self.shard_lost(shard) {
                continue;
            }
            let primary = self.node_client(addr)?;
            let replica = self
                .replica_addrs
                .get(shard)
                .and_then(Option::as_deref)
                .filter(|_| replicas && written.is_none())
                .map(|replica| self.node_client(replica))
                .transpose()?;
            let meant = written.map(|shards| (addr.clone(), shards[shard].clone()));
            let task = tokio::spawn(async move {
                let started = std::time::Instant::now();
                let failed = FailedCopy::default();
                let read = async {
                    match &meant {
                        Some((addr, meant)) => {
                            read_written_backend(shard, addr, primary, meant).await
                        }
                        None => read_backend((shard, &failed), primary, replica).await,
                    }
                };
                let late = || failed.timed_out(shard as u32, backend_read_timed_out());
                let read = match deadline {
                    Some(deadline) => by_deadline(deadline, read, late).await,
                    None => read.await,
                };
                (started.elapsed(), read)
            });
            tasks.push((shard, task));
        }
        Ok(tasks)
    }

    /// The embedding the product shards hold, read from each one's vector
    /// backend: on a clustered route the vectors live elsewhere, but the
    /// shards still state the model. `None` without product shards.
    pub(in crate::coordinator) async fn product_embedding(
        &self,
    ) -> Result<Option<crate::pb::VectorEmbedding>, Status> {
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        let deadline = self.fanout_deadline();
        for (shard, addr) in self.node_addrs.iter().enumerate() {
            let mut client = self.node_client(addr)?;
            let asked = self.shard_call(shard, deadline);
            tasks.push(tokio::spawn(async move {
                let call = client.get_vector_backend(crate::pb::GetVectorBackendRequest {});
                asked.answer("embedding preflight", call).await
            }));
        }
        let mut held = None;
        for (shard, task) in tasks.into_iter().enumerate() {
            let backend = task.await.map_err(|error| {
                Status::internal(format!("embedding preflight failed: {error}"))
            })??;
            hold_embedding(&mut held, &backend, shard)?;
        }
        Ok(held.flatten())
    }

    /// The clustered backend's live identity, when one is configured.
    #[cfg(feature = "net")]
    pub(in crate::coordinator) async fn clustered_quality_identity(
        &self,
    ) -> Result<Option<crate::clustered_turbovec::ClusteredQualityIdentity>, Status> {
        match &self.clustered_vectors {
            Some(clustered) => clustered.quality_identity().await.map(Some),
            None => Ok(None),
        }
    }

    #[cfg(not(feature = "net"))]
    pub(in crate::coordinator) async fn clustered_quality_identity(
        &self,
    ) -> Result<Option<crate::clustered_turbovec::ClusteredQualityIdentity>, Status> {
        Ok(None)
    }
}
