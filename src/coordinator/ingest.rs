//! Mapped document ingestion under topology and write barriers.

use super::write_parts::{stored_by_all, Part};
use super::*;
use std::future::Future;
use std::time::Duration;
use tokio::time::Instant;

impl CoordinatorServiceImpl {
    /// Read the opening `RoutedMappedBind` message naming the target collection
    /// for a routed mapped ingest stream.
    pub async fn routed_bind(
        inbound: &mut (impl tokio_stream::Stream<Item = Result<RoutedIngestMappedRequest, Status>>
                  + Unpin),
    ) -> Result<crate::pb::RoutedMappedBind, Status> {
        match tokio_stream::StreamExt::next(inbound).await.transpose()? {
            Some(RoutedIngestMappedRequest {
                payload: Some(crate::pb::routed_ingest_mapped_request::Payload::Bind(bind)),
            }) => Ok(bind),
            _ => Err(Status::invalid_argument(
                "first RoutedIngestMappedRequest must be a RoutedMappedBind",
            )),
        }
    }

    /// Routed mapped ingest after its bind was read (and, on a collection
    /// set, resolved): the write gate, the topology snapshot, and the
    /// per-shard fan-out.
    pub async fn routed_ingest_mapped_bound<S>(
        &self,
        bind: crate::pb::RoutedMappedBind,
        inbound: S,
    ) -> Result<RoutedIngestMappedResponse, Status>
    where
        S: tokio_stream::Stream<Item = Result<RoutedIngestMappedRequest, Status>> + Unpin + Send,
    {
        self.routed_ingest_mapped_by(None, bind, inbound).await
    }

    /// [`Self::routed_ingest_mapped_bound`], waiting for the shards until `until` at the
    /// latest ([`answers_by`]).
    pub(crate) async fn routed_ingest_mapped_by<S>(
        &self,
        until: Option<Instant>,
        bind: crate::pb::RoutedMappedBind,
        mut inbound: S,
    ) -> Result<RoutedIngestMappedResponse, Status>
    where
        S: tokio_stream::Stream<Item = Result<RoutedIngestMappedRequest, Status>> + Unpin + Send,
    {
        // Gate before snapshotting: a write that arrived during a cutover
        // must resume into the new map, never retain the old snapshot while
        // waiting behind the final-tail barrier.
        let _write_guard = if self.live_topology.is_some() {
            Some(self.write_gate.clone().read_owned().await)
        } else {
            None
        };
        if let Some(snapshot) = self.request_snapshot() {
            return Box::pin(snapshot.routed_ingest_mapped_by(until, bind, inbound)).await;
        }
        if bind.required_topology_generation == 0 {
            return Err(Status::invalid_argument(
                "routed writes require required_topology_generation; zero is not accepted",
            ));
        }
        self.require_topology_generation(bind.required_topology_generation)?;
        let shards = self.shards_to_write()?;
        // Ingest lands rows on shards that must score alike, and each on the
        // shard its key belongs to: a fleet that already scores in two
        // spaces, or holds a node of another shard, is refused before a row
        // moves.
        self.ingest_vector_identity(&shards).await?;
        let mapped_bind = bind
            .bind
            .ok_or_else(|| Status::invalid_argument("routed mapped bind is missing bind"))?;
        check_routed_embedding(&mapped_bind)?;
        // Evaluate any configured placement tree over each document's columns
        // to select its target leaf; shards stamp their pinned leaf code.
        let placer = match self.placement.as_ref() {
            Some(placement) => Some(PlacementRouter::new(
                Arc::clone(placement),
                &mapped_bind,
                self.derived.clone(),
            )?),
            None => None,
        };
        let batches = self
            .route_mapped_documents(&mapped_bind, placer.as_ref(), &mut inbound)
            .await?;
        self.send_routed_batches(&shards, batches, until).await
    }

    /// Route every document of the stream to its shard's batch, each batch
    /// opening with the bind.
    async fn route_mapped_documents<S>(
        &self,
        mapped_bind: &crate::pb::MappedBind,
        placer: Option<&PlacementRouter>,
        inbound: &mut S,
    ) -> Result<Vec<Vec<crate::pb::IngestMappedRequest>>, Status>
    where
        S: tokio_stream::Stream<Item = Result<RoutedIngestMappedRequest, Status>> + Unpin + Send,
    {
        let mut batches: Vec<Vec<crate::pb::IngestMappedRequest>> =
            vec![Vec::new(); self.node_addrs.len()];
        let mut position = 0u64;
        while let Some(message) = tokio_stream::StreamExt::next(inbound).await.transpose()? {
            let document = match message.payload {
                Some(crate::pb::routed_ingest_mapped_request::Payload::Document(document)) => {
                    document
                }
                Some(crate::pb::routed_ingest_mapped_request::Payload::Bind(_)) => {
                    return Err(Status::invalid_argument(
                        "routed mapped bind repeats mid-stream",
                    ))
                }
                None => {
                    return Err(Status::invalid_argument(
                        "empty RoutedIngestMappedRequest payload",
                    ))
                }
            };
            let leaf = match placer {
                Some(placer) => {
                    Some(placer.leaf_of(&document.document, position, &document.stable_key)?)
                }
                None => None,
            };
            position += 1;
            let (_, shard) = self
                .route_stable_key_in(&document.stable_key, leaf)
                .map_err(Status::invalid_argument)?;
            if batches[shard].is_empty() {
                batches[shard].push(crate::pb::IngestMappedRequest {
                    payload: Some(crate::pb::ingest_mapped_request::Payload::Bind(
                        mapped_bind.clone(),
                    )),
                });
            }
            batches[shard].push(crate::pb::IngestMappedRequest {
                payload: Some(crate::pb::ingest_mapped_request::Payload::RoutedDocument(
                    document,
                )),
            });
        }
        Ok(batches)
    }

    /// Send each non-empty batch to its shard, by name, and total the answers
    /// in shard order. Each shard stores its part by itself, so the answers of all
    /// are awaited, until `until` at the latest: the error says what each one has.
    async fn send_routed_batches(
        &self,
        shards: &[crate::pb::ShardIdentity],
        batches: Vec<Vec<crate::pb::IngestMappedRequest>>,
        until: Option<Instant>,
    ) -> Result<RoutedIngestMappedResponse, Status> {
        if until.is_some_and(|until| until <= Instant::now()) {
            return Err(Status::deadline_exceeded(
                "the time that the caller gave this write was over before any shard got its part",
            ));
        }
        let mut calls = Vec::new();
        let mut parts = Vec::new();
        for (shard, batch) in batches.into_iter().enumerate() {
            if batch.is_empty() {
                continue;
            }
            let addr = self.node_addrs[shard].clone();
            let mut client = self.node_client(&addr)?;
            let name = shards[shard].clone();
            parts.push((shard, addr));
            calls.push(async move { super::sent_again::ingest(&mut client, &name, batch).await });
        }
        let mut tasks = tokio::task::JoinSet::new();
        for (part, call) in calls.into_iter().enumerate() {
            tasks.spawn(async move { (part, by(until, call).await) });
        }
        let mut answers: Vec<_> = parts.iter().map(|_| None).collect();
        while let Some(ended) = tasks.join_next().await {
            if let Ok((part, answer)) = ended {
                answers[part] = Some(answer);
            }
        }
        let answered = |((shard, addr), answer): (_, Option<_>)| Part {
            shard,
            addr,
            answer: answer.unwrap_or_else(|| Err(Status::internal("routed ingest task failed"))),
        };
        let shards = stored_by_all(parts.into_iter().zip(answers).map(answered).collect())?;
        Ok(RoutedIngestMappedResponse {
            added: shards.iter().map(|shard| shard.added).sum(),
            parents: shards.iter().map(|shard| shard.parents).sum(),
            served_topology_generation: self.topology_generation,
            already_stored: shards.iter().map(|shard| shard.already_stored).sum(),
            shards,
        })
    }
}

/// When a write that its caller gives up after `timeout` stops waiting for its shards, so
/// that there is time left to say what each of them has.
pub(crate) fn answers_by(timeout: Option<Duration>) -> Option<Instant> {
    let timeout = timeout?;
    let reserve = (timeout / 10).min(super::request_policy::ASSEMBLY_RESERVE);
    Instant::now().checked_add(timeout - reserve)
}

/// The answer of `call`, if it comes before `until`.
async fn by<T>(
    until: Option<Instant>,
    call: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    let Some(until) = until else {
        return call.await;
    };
    let answer = tokio::time::timeout_at(until, call).await;
    answer.unwrap_or_else(|_| {
        Err(Status::deadline_exceeded(
            "the shard has not answered within the time that the caller gave this write",
        ))
    })
}

/// Refuse a routed bind whose embedding no shard would accept, before any
/// document is routed: a stream with no documents contacts no shard.
fn check_routed_embedding(bind: &crate::pb::MappedBind) -> Result<(), Status> {
    let extractor = crate::mapping::Extractor::with_definition(
        &bind.descriptor_set,
        &bind.message_type,
        &bind.body_path,
        bind.index_definition.as_ref(),
    )?;
    let derived = extractor.plan().vector_binding.as_ref();
    let derived = derived.ok_or_else(|| Status::internal("the plan derived no vector binding"))?;
    crate::mapped_vector::bind(derived, bind.vector_embedding.as_ref())?;
    Ok(())
}
