//! The atomic cutover of a live reshard to its children.

use std::path::Path;

use crate::http2::Channel;

use crate::config::{ShardMap, ShardMapShard};
use crate::pb::search_service_client::SearchServiceClient;

use super::{catch_up_children_once, health_of, write_toml_atomic, LiveReshardState};

/// Freeze old-generation writes, catch up and verify the final WAL prefix,
/// durably publish the map file, atomically swap the live coordinator map,
/// and release the barrier. Queries continue on their frozen old snapshots.
///
/// `shard_map_path` is the coordinator's live map: the children take the
/// source's entry in it, and every other shard, the placement tree and
/// the derived columns stay as they are. A map that is missing, is not at
/// the old generation, does not hold the source at its recorded range, or
/// that the coordinator would not serve with the children in it (a child
/// at another shard's endpoint, say) refuses before anything is frozen.
/// The map is read and checked again under the freeze, and that copy is
/// the one the children enter.
pub async fn atomic_live_cutover(
    coordinator: &str,
    state: &LiveReshardState,
    state_path: &Path,
    shard_map_path: &Path,
) -> Result<LiveReshardState, String> {
    // Checked here so a map the children cannot enter never freezes writes.
    children_map(&crate::config::load_shard_map(shard_map_path)?, state)?;
    let endpoint =
        tonic::transport::Endpoint::from_shared(crate::security::process_secure_url(coordinator))
            .map_err(|error| format!("invalid coordinator address: {error}"))?;
    let endpoint = crate::security::secure_endpoint(endpoint)?;
    let limit = crate::http2::Keepalive::default().timeout;
    let mut control = SearchServiceClient::new(crate::http2::watching(endpoint, limit))
        .max_decoding_message_size(crate::MAX_MESSAGE_BYTES)
        .max_encoding_message_size(crate::MAX_MESSAGE_BYTES);
    let frozen = control
        .freeze_topology_writes(crate::pb::FreezeTopologyWritesRequest {
            collection: String::new(),
            required_topology_generation: state.old_topology_generation,
        })
        .await
        .map_err(|error| format!("freeze topology writes: {error}"))?
        .into_inner();
    let token = frozen.cutover_token;
    let mut durable_map_published = false;
    let result = async {
        let caught_up = catch_up_children_once(state).await?;
        caught_up.write(state_path)?;
        require_every_row(&caught_up).await?;
        let live_map = crate::config::load_shard_map(shard_map_path)?;
        let map = children_map(&live_map, &caught_up)?;
        write_toml_atomic(shard_map_path, &map, "shard map")?;
        durable_map_published = true;
        publish(&mut control, token, &map).await?;
        Ok(caught_up)
    }
    .await;
    if result.is_err() && !durable_map_published {
        let _ = control
            .abort_topology_cutover(crate::pb::AbortTopologyCutoverRequest {
                collection: String::new(),
                cutover_token: token,
            })
            .await;
    }
    match result {
        Err(error) if durable_map_published => Err(format!(
            "{error}; the new shard map is durable at {} and the coordinator remains write-frozen. Retry publication or restart the coordinator from that map before accepting writes",
            shard_map_path.display()
        )),
        other => other,
    }
}

/// Refuse children that lack a row of the source. The freeze stops routed
/// writes through the coordinator, so a write that goes to the source
/// itself can still land after the last round read the log. Published
/// children would not have it, and nothing would send it later. A round
/// takes a row that was added, and refuses a source that deleted one.
pub(super) async fn require_every_row(state: &LiveReshardState) -> Result<(), String> {
    let source = health_of(&state.source, "source", Default::default()).await?;
    if state.covers(&source) {
        return Ok(());
    }
    if source.deleted_docs != 0 {
        return Err(format!(
            "a row was deleted or replaced at the source {} during the cutover, past the freeze \
             of routed writes, and the children still have it; a live reshard cannot take a \
             delete, so build the children again from a new baseline",
            state.source
        ));
    }
    // On a shard that takes vectors, no reader of the log gets an open row.
    if source.dim != 0 && source.document_slots > source.num_vectors {
        return Err(format!(
            "the source {} holds {} documents and {} vectors: a document waits for its vector, \
             and the children do not get the row before it has one; send the vector and cut over \
             again. If none is to come, delete the document, and build the children again from a \
             new baseline",
            state.source, source.document_slots, source.num_vectors
        ));
    }
    Err(format!(
        "the source {} was written to during the cutover, past the freeze of routed writes, and \
         the children do not have those writes; stop the writer and cut over again",
        state.source
    ))
}

/// The live map's entry for `source`, by normalized address.
fn source_entry(map: &ShardMap, source: &str) -> Result<usize, String> {
    let source = crate::config::normalize_addr(source.to_string());
    map.shards
        .iter()
        .position(|shard| crate::config::normalize_addr(shard.addr.clone()) == source)
        .ok_or_else(|| format!("the live shard map has no shard at the source {source}"))
}

/// The hash range the live map gives the shard served at `source`: the
/// range a live reshard of that shard must tile.
pub fn source_range_in(map: &ShardMap, source: &str) -> Result<(u64, u64), String> {
    let entry = &map.shards[source_entry(map, source)?];
    entry.hash_lo.zip(entry.hash_hi).ok_or_else(|| {
        format!(
            "the live shard map gives the source {} no hash range; a live reshard needs a \
             hash-ranged map",
            entry.addr
        )
    })
}

/// The live map at the new generation with the children in the source's
/// place: they take its position and its placement code, and every other
/// shard, the placement tree and the derived columns are kept. The result
/// passes every check the coordinator makes before it serves a map.
pub(super) fn children_map(live: &ShardMap, state: &LiveReshardState) -> Result<ShardMap, String> {
    if live.generation != state.old_topology_generation {
        return Err(format!(
            "the live shard map is at generation {}, but this reshard was started from \
             generation {}",
            live.generation, state.old_topology_generation
        ));
    }
    let index = source_entry(live, &state.source)?;
    let range = source_range_in(live, &state.source)?;
    if range != (state.source_hash_lo, state.source_hash_hi) {
        return Err(format!(
            "the live shard map gives the source {} the range {}..={}, but this reshard was \
             started for {}..={}",
            state.source, range.0, range.1, state.source_hash_lo, state.source_hash_hi
        ));
    }
    let placement = live.shards[index].placement;
    let children = state.children.iter().map(|child| ShardMapShard {
        addr: child.addr.clone(),
        replica: child.replica.clone(),
        slot_offset: Some(child.slot_offset),
        slot_limit: None,
        hash_lo: Some(child.hash_lo),
        hash_hi: Some(child.hash_hi),
        placement,
    });
    let mut map = live.clone();
    map.generation = state.new_topology_generation;
    map.shards.splice(index..=index, children);
    if let Some(shard) = map.shards.iter().find(|shard| shard.slot_offset.is_none()) {
        return Err(format!(
            "the live shard map states no slot_offset for the shard at {}; routed writes are \
             checked against it, so add the node's before the cutover",
            shard.addr
        ));
    }
    crate::coordinator::check_shard_map(&map).map_err(|error| {
        format!("the shard map with the children in it is not one the coordinator serves: {error}")
    })?;
    Ok(map)
}

/// Swap the coordinator's live map under the cutover token.
async fn publish(
    control: &mut SearchServiceClient<Channel>,
    token: u64,
    map: &ShardMap,
) -> Result<(), String> {
    let shards = map
        .shards
        .iter()
        .map(|shard| crate::pb::PublishedTopologyShard {
            addr: shard.addr.clone(),
            replica: shard.replica.clone().unwrap_or_default(),
            hash_lo: shard.hash_lo.unwrap_or_default(),
            hash_hi: shard.hash_hi.unwrap_or_default(),
            has_placement: shard.placement.is_some(),
            placement: shard.placement.unwrap_or_default(),
            slot_offset: shard.slot_offset,
        })
        .collect();
    let published = control
        .publish_topology(crate::pb::PublishTopologyRequest {
            collection: String::new(),
            cutover_token: token,
            generation: map.generation,
            shards,
            placement: map.placement.as_ref().map(|tree| tree.to_proto()),
        })
        .await
        .map_err(|error| format!("publish topology: {error}"))?
        .into_inner();
    if published.topology_generation != map.generation {
        return Err("coordinator echoed the wrong topology generation".to_string());
    }
    Ok(())
}
