//! Mapped document ingestion under topology and write barriers.

use super::written_shards::write_failed;
use super::*;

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
            return Box::pin(snapshot.routed_ingest_mapped_bound(bind, inbound)).await;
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
        self.send_routed_batches(&shards, batches).await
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
    /// in shard order.
    async fn send_routed_batches(
        &self,
        shards: &[crate::pb::ShardIdentity],
        batches: Vec<Vec<crate::pb::IngestMappedRequest>>,
    ) -> Result<RoutedIngestMappedResponse, Status> {
        let mut tasks = tokio::task::JoinSet::new();
        let is_alone = batches.iter().filter(|batch| !batch.is_empty()).count() == 1;
        for (shard, batch) in batches.into_iter().enumerate() {
            if batch.is_empty() {
                continue;
            }
            let addr = self.node_addrs[shard].clone();
            let mut client = self.node_client(&addr)?;
            let name = shards[shard].clone();
            tasks.spawn(async move {
                let response = super::sent_again::ingest(&mut client, &name, batch)
                    .await
                    .map_err(|error| part_failed(shard, &addr, error, is_alone))?;
                Ok::<_, Status>((shard, addr, response))
            });
        }
        let mut shards = Vec::new();
        let mut added = 0u64;
        let mut parents = 0u64;
        let mut already_stored = 0u64;
        while let Some(result) = tasks.join_next().await {
            let (shard, addr, response) = result.map_err(|error| {
                Status::internal(format!("routed ingest task failed: {error}"))
            })??;
            added = added.saturating_add(response.added);
            parents = parents.saturating_add(response.parents);
            already_stored = already_stored.saturating_add(response.already_stored);
            shards.push(RoutedShardIngest {
                shard: shard as u32,
                addr,
                added: response.added,
                parents: response.parents,
                first_id: response.first_id,
                already_stored: response.already_stored,
            });
        }
        shards.sort_by_key(|result| result.shard);
        Ok(RoutedIngestMappedResponse {
            added,
            parents,
            served_topology_generation: self.topology_generation,
            shards,
            already_stored,
        })
    }
}

/// `error` of the shard that a part of a routed write went to. A shard that took nothing says
/// that the call can be sent again, which holds for the whole write only if that part
/// `is_alone`: another shard can have stored its own.
fn part_failed(shard: usize, addr: &str, error: Status, is_alone: bool) -> Status {
    let error = write_failed(shard, addr, error);
    if is_alone || error.code() != tonic::Code::Aborted {
        return error;
    }
    Status::failed_precondition(format!(
        "{}; other shards can have stored their part of this write",
        error.message()
    ))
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

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    #[test]
    fn only_a_write_to_one_shard_can_be_sent_again() {
        let busy = || Status::aborted("it takes one stream at a time");
        let of_one = part_failed(1, "node", busy(), true);
        assert_eq!(of_one.code(), Code::Aborted);
        let of_many = part_failed(1, "node", busy(), false);
        assert_eq!(of_many.code(), Code::FailedPrecondition);
        assert!(of_many.message().contains("shard 1 (node)"), "{of_many}");
        let down = part_failed(1, "node", Status::unavailable("down"), false);
        assert_eq!(down.code(), Code::Unavailable);
    }
}
