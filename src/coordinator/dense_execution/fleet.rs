//! Live filter selectivity and fleet-wide vector identity preflights.

use super::provider::is_configured_ann;
use super::*;
use crate::coordinator::request_scope::awaited_until;
use crate::coordinator::shard_asks::FailedCopy;
use crate::coordinator::written_shards::write_failed;
use crate::pb::{QueryStage, ShardIdentity};
use crate::shard_name;

/// A shard's vector backend, with the primary's error when its replica
/// answered for it.
type BackendAnswer = (crate::pb::GetVectorBackendResponse, Option<Status>);

type BackendRead = tokio::task::JoinHandle<(Duration, Result<BackendAnswer, Status>)>;

/// What shard `shard` said of its vector backend, and how long that took.
#[derive(Clone)]
pub(super) struct ShardRead {
    pub(super) shard: usize,
    elapsed: Duration,
    pub(super) backend: Result<BackendAnswer, Status>,
}

impl ShardRead {
    /// Whether the shard's primary answered.
    pub(super) fn by_primary(&self) -> bool {
        matches!(self.backend, Ok((_, None)))
    }

    /// What a relay answered without.
    pub(super) fn lacks(&self) -> &[crate::pb::QueryIssue] {
        self.backend.as_ref().map_or(&[], |(at, _)| &at.issues)
    }
}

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
    mut request: crate::pb::GetVectorBackendRequest,
) -> Result<BackendAnswer, Status> {
    let error = match primary.get_vector_backend(request.clone()).await {
        Ok(backend) => return Ok((backend.into_inner(), None)),
        Err(error) => error,
    };
    let asked = replica.filter(|_| crate::query_status::replica_may_answer(&error));
    let Some(mut replica) = asked else {
        return Err(error);
    };
    failed.primary(&error);
    request.caller_timeout_ms = failed.time_left_ms(request.caller_timeout_ms);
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
    request: crate::pb::GetVectorBackendRequest,
) -> Result<BackendAnswer, Status> {
    let request = shard_name::meant_for(meant, request);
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
        held.walks |= seen.walks;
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
        let all = 0..self.node_addrs.len();
        let deadline = self.request_deadline();
        let reads = self
            .read_backends_of(all, written, written.is_none(), deadline)
            .await?;
        self.agreed_identity(reads, written.is_none())
    }

    /// What every shard the request still asks says of its vector backend by
    /// `deadline`. With `replicas`, a replica answers for a primary that
    /// fails on its own. Records nothing about the shards.
    pub(super) async fn read_backends(
        &self,
        replicas: bool,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Vec<ShardRead>, Status> {
        let all = 0..self.node_addrs.len();
        self.read_backends_of(all, None, replicas, deadline).await
    }

    /// As [`Self::read_backends`], of `shards` alone, and with `written` of the
    /// primaries named there.
    async fn read_backends_of(
        &self,
        shards: impl Iterator<Item = usize>,
        written: Option<&[ShardIdentity]>,
        replicas: bool,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Vec<ShardRead>, Status> {
        let mut reads = Vec::new();
        for (shard, task) in self.spawn_backend_reads(shards, written, replicas, deadline)? {
            let (elapsed, backend) = task
                .await
                .map_err(|error| Status::internal(format!("provider preflight failed: {error}")))?;
            if matches!(&backend, Err(error) if self.does_without(shard, error)) {
                continue;
            }
            reads.push(ShardRead {
                shard,
                elapsed,
                backend,
            });
        }
        Ok(reads)
    }

    /// Whether a scan can tell more of why these reads failed than they do. A
    /// relay with one node gone refuses the read, and its scan names the node.
    pub(super) fn scan_may_name_lost_nodes(&self, reads: &[ShardRead]) -> bool {
        let over_many = |shard: usize| {
            let addr = std::slice::from_ref(&self.node_addrs[shard]);
            self.health.leaves(addr).iter().any(|leaves| *leaves > 1)
        };
        let explained =
            |read: &ShardRead| read.by_primary() || read.backend.is_err() && over_many(read.shard);
        self.query_read_versions.is_some()
            && !reads.iter().all(ShardRead::by_primary)
            && reads.iter().all(explained)
    }

    /// Whether a scan beside `read` went on without every node that the read lacks,
    /// so that the two are of the same shards.
    pub(super) fn scanned_without(&self, read: &ShardRead) -> bool {
        self.shard_lost(read.shard) || self.lost_below(read.shard, read.lacks())
    }

    /// `reads` with every relay that refused asked again without the nodes a
    /// scan has lost below it since.
    pub(super) async fn read_without_lost_nodes(
        &self,
        mut reads: Vec<ShardRead>,
    ) -> Result<Vec<ShardRead>, Status> {
        let refused = reads.iter().filter(|read| read.backend.is_err());
        let again: Vec<usize> = refused
            .map(|read| read.shard)
            .filter(|shard| !self.known_left_out(*shard).is_empty())
            .collect();
        let deadline = self.request_deadline();
        for fresh in self
            .read_backends_of(again.into_iter(), None, true, deadline)
            .await?
        {
            let old = reads.iter_mut().find(|read| read.shard == fresh.shard);
            *old.expect("only shards read before are read again") = fresh;
        }
        Ok(reads)
    }

    /// Verify uniform vector provider kind, scoring fingerprint, and dimension
    /// across the shards that were read. When `require_configured` is set,
    /// unconfigured shards also fail preflight; otherwise they are skipped. A
    /// request that accepts a partial answer goes on without a shard that
    /// could not be read.
    pub(super) fn agreed_identity(
        &self,
        reads: Vec<ShardRead>,
        require_configured: bool,
    ) -> Result<FleetVectorIdentity, Status> {
        let mut agreement = FleetAgreement::default();
        for read in reads {
            let shard = read.shard;
            let Some(backend) = self.backend_answer(read)? else {
                continue;
            };
            let addr = &self.node_addrs[shard];
            self.note_leaf_shards(shard, &backend)?;
            let Some(descriptor) = backend.descriptor else {
                if require_configured {
                    return Err(Status::failed_precondition(format!(
                        "provider preflight: shard {shard} ({addr}) has no vector backend \
                         configured"
                    )));
                }
                continue;
            };
            self.note_vector_rows(shard, backend.num_vectors);
            let walks = is_configured_ann(descriptor.quality_contract());
            self.health.walks_reported(addr, walks);
            let seen = FleetVectorIdentity {
                walks,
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
    pub(super) fn backend_answer(
        &self,
        read: ShardRead,
    ) -> Result<Option<crate::pb::GetVectorBackendResponse>, Status> {
        let shard = read.shard;
        match read.backend {
            // A scan beside the read lost the whole of it since.
            Ok((backend, _)) if !backend.issues.is_empty() && self.shard_lost(shard) => Ok(None),
            Ok((backend, None)) => {
                self.first_read_told(shard, backend.coverage, backend.issues.clone())?;
                Ok(Some(backend))
            }
            Ok((backend, Some(primary_error))) => {
                self.shard_failed_over(shard, QueryStage::Admission, &primary_error);
                Ok(Some(backend))
            }
            // A scan beside the read went on without it already.
            Err(_) if self.shard_lost(shard) => Ok(None),
            Err(error) if self.lose_shard(shard, QueryStage::Admission, &error, read.elapsed) => {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// One backend read per shard of `shards` the request still asks, each
    /// bounded by `deadline`: of the primaries named in `written`, or for a
    /// read where, with `replicas`, a replica answers for a primary that fails
    /// on its own.
    fn spawn_backend_reads(
        &self,
        shards: impl Iterator<Item = usize>,
        written: Option<&[ShardIdentity]>,
        replicas: bool,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Vec<(usize, BackendRead)>, Status> {
        let mut tasks = Vec::new();
        for shard in shards {
            if self.shard_lost(shard) || self.leaves_alone(shard) {
                continue;
            }
            let addr = &self.node_addrs[shard];
            let primary = self.node_client(addr)?;
            let replica = self
                .replica_addrs
                .get(shard)
                .and_then(Option::as_deref)
                .filter(|_| replicas && written.is_none())
                .map(|replica| self.node_client(replica))
                .transpose()?;
            let mut request = self.backend_request_of(shard);
            request.allow_partial_results = written.is_none() && self.may_read_partly(shard);
            let meant = written.map(|shards| (addr.clone(), shards[shard].clone()));
            let deadline = deadline.map(|deadline| self.deadline_of(shard, deadline));
            let (scope, address) = (self.request_scope.clone(), addr.clone());
            let task = tokio::spawn(async move {
                let started = std::time::Instant::now();
                let failed = Arc::new(FailedCopy::until(deadline));
                let read = async {
                    match &meant {
                        Some((addr, meant)) => {
                            read_written_backend(shard, addr, primary, meant, request).await
                        }
                        None => read_backend((shard, &failed), primary, replica, request).await,
                    }
                };
                let clock = Arc::clone(&failed);
                let late = move || clock.timed_out(shard as u32, backend_read_timed_out());
                let awaited = deadline
                    .zip(scope)
                    .map(|(until, scope)| scope.awaits((shard, &address), until, late.clone()));
                let read = match deadline {
                    Some(deadline) => awaited_until((deadline, awaited), read, late).await,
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
        let shards = 0..self.node_addrs.len();
        let ask = |shard, mut client: crate::link::NodeLink| {
            let request = self.backend_request_of(shard);
            async move { client.get_vector_backend(request).await }
        };
        let backends = self
            .ask_shards(QueryStage::Dense, "embedding preflight", shards, ask)
            .await?;
        let mut held = None;
        for (shard, backend) in backends {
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
