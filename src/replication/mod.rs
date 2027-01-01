//! Durable single-writer WAL catch-up for one primary/replica pair, and
//! the live tail of a source shard into the children of a split.
//!
//! The primary exports only a flushed generation-clock prefix. Applying that
//! prefix is idempotent by positional tip: a crash after target flush but
//! before cursor persistence causes the retry to skip rows already present,
//! while gaps and partial rows fail loudly. Deletes and replacements already
//! have idempotent node contracts.
//!
//! Consecutive append records share one stream (`batch`); a record is
//! admitted against the tips and checked for one stable key per row before
//! it is held. Keyed rows travel several to a stream under the per-row key
//! value `replication_wire` defines, and document streams are marked as WAL
//! replay so logged derived values are verified rather than derived
//! again. The live reshard tail routes each keyed row to its child alone,
//! and applies the source's mapped binding to every child.
//!
//! Every call names the shard it is meant for, so no log is read from, or
//! written to, another shard that answers at the address.

mod append;
mod batch;
mod binding;
mod child_tail;
#[cfg(test)]
pub(crate) mod cut_off_round_tests;
mod cutover;
#[cfg(test)]
mod half_row_tests;
#[cfg(test)]
mod half_stored_calls_tests;
mod live;
#[cfg(test)]
mod live_fixture;
#[cfg(test)]
mod open_row_tests;
pub(crate) mod progress;
#[cfg(test)]
mod progress_tests;
#[cfg(test)]
mod restart_tests;
#[cfg(test)]
mod restore_tests;
mod sync;
#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};

use crate::http2::Channel;
use serde::{Deserialize, Serialize};
use tonic::service::interceptor::InterceptedService;

use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{HealthRequest, HealthResponse, ShardIdentity};
use crate::shard_name::NamesShard;

pub use self::cutover::{atomic_live_cutover, source_range_in};
pub use self::live::{
    catch_up_children_once, catch_up_children_once_within, initialize_live_reshard, LiveSource,
};
pub(crate) use self::sync::sync_round;
pub use self::sync::{is_behind, is_behind_within, sync_once, sync_once_within};
pub use crate::replication_wire::{
    decode_replay_first_id, decode_stable_keys, encode_replay_first_id, encode_stable_keys,
    plan_keyed_streams, FOLLOW_TURN_METADATA, MAX_STREAM_KEY_BYTES, REPLICA_WRITE_METADATA,
    STABLE_KEYS_METADATA, WAL_REPLAY_METADATA,
};

/// One child of a live reshard: where it serves, the hash range and
/// slots it takes, its tips when the baseline was installed, and how far
/// the tail has moved each of them since. The empty slot of a row without
/// a document counts like any other.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveChild {
    pub addr: String,
    pub replica: Option<String>,
    pub hash_lo: u64,
    pub hash_hi: u64,
    pub slot_offset: u64,
    pub base_vectors: u64,
    pub base_document_slots: u64,
    pub applied_vectors: u64,
    pub applied_documents: u64,
}

impl LiveChild {
    /// The rows the child has at the recorded point.
    fn rows(&self) -> u64 {
        let vectors = self.base_vectors + self.applied_vectors;
        vectors.max(self.base_document_slots + self.applied_documents)
    }
}

/// The durable cursor of a live reshard: the source and the hash range
/// it serves, the source log position the children hold through, and the
/// topology generations it moves between.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveReshardState {
    pub source: String,
    pub source_hash_lo: u64,
    pub source_hash_hi: u64,
    /// The source's first id. A state recorded without it takes it from the
    /// source in the next round.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_slot_offset: Option<u64>,
    pub source_wal_generation: u64,
    pub source_clock: u64,
    /// The identity of the source log the children follow.
    pub source_log_id: String,
    pub old_topology_generation: u64,
    pub new_topology_generation: u64,
    pub children: Vec<LiveChild>,
}

impl LiveReshardState {
    pub fn load(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("read live-reshard state {}: {error}", path.display()))?;
        toml::from_str(&text)
            .map_err(|error| format!("parse live-reshard state {}: {error}", path.display()))
    }

    pub fn write(&self, path: &Path) -> Result<(), String> {
        write_toml_atomic(path, self, "live-reshard state")
    }

    /// The children must tile the source's hash range: no gap, no
    /// overlap, no inversion, and nothing outside it.
    fn validate_child_ranges(&self) -> Result<(), String> {
        let (source_lo, source_hi) = (self.source_hash_lo, self.source_hash_hi);
        if source_lo > source_hi {
            return Err(format!(
                "live reshard source range {source_lo}..={source_hi} is inverted"
            ));
        }
        let mut ranges: Vec<(u64, u64)> = self
            .children
            .iter()
            .map(|child| (child.hash_lo, child.hash_hi))
            .collect();
        ranges.sort_unstable();
        let Some(&(_, end)) = ranges.last() else {
            return Err("live reshard requires at least one child".to_string());
        };
        let mut expected = Some(source_lo);
        for (lo, hi) in ranges {
            if expected != Some(lo) || lo > hi {
                return Err(format!(
                    "live child ranges have a gap, overlap, or inversion at {lo}..={hi}; the \
                     children must tile the source's {source_lo}..={source_hi}"
                ));
            }
            expected = hi.checked_add(1);
        }
        if end != source_hi {
            return Err(format!(
                "live child ranges end at {end}, not at the source's {source_hi}"
            ));
        }
        Ok(())
    }

    /// Whether `source` holds exactly the rows the children are recorded
    /// with: nothing was written there since. A seal alone, or a compaction
    /// that rewrites the same rows, changes nothing.
    fn covers(&self, source: &HealthResponse) -> bool {
        let rows: u64 = self.children.iter().map(LiveChild::rows).sum();
        source.deleted_docs == 0 && source.num_vectors.max(source.document_slots) == rows
    }

    /// The child whose range holds the stable key's hash.
    fn route(&self, key: &[u8]) -> Result<usize, String> {
        let hash = crate::coordinator::stable_routing_hash(key);
        self.children
            .iter()
            .position(|child| hash >= child.hash_lo && hash <= child.hash_hi)
            .ok_or_else(|| format!("stable hash {hash} is outside every child range"))
    }
}

/// Write `value` as TOML beside `path`, sync it, rename it into place,
/// and sync the directory. `what` names the record in failures.
fn write_toml_atomic<T: Serialize>(path: &Path, value: &T, what: &str) -> Result<(), String> {
    static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|error| format!("create {what} dir {}: {error}", parent.display()))?;
    let tmp = PathBuf::from(format!(
        "{}.tmp.{}.{}",
        path.display(),
        std::process::id(),
        SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let bytes = toml::to_string(value).map_err(|error| format!("encode {what}: {error}"))?;
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&tmp)
            .map_err(|error| format!("create {}: {error}", tmp.display()))?;
        file.write_all(bytes.as_bytes())
            .and_then(|()| file.sync_all())
            .map_err(|error| format!("write {}: {error}", tmp.display()))?;
    }
    std::fs::rename(&tmp, path).map_err(|error| format!("publish {}: {error}", path.display()))?;
    crate::postings::fsync_parent(path)
        .map_err(|error| format!("fsync {what} {}: {error}", path.display()))
}

/// How far one replica has applied one primary's log.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaCursor {
    pub primary: String,
    pub replica: String,
    pub wal_generation: u64,
    pub clock: u64,
    /// The identity of the primary log the cursor is in
    /// (`HealthResponse::wal_log_id`). Empty only before the first
    /// catch-up of a cursor at clock 0, which adopts the primary's live
    /// log.
    #[serde(default)]
    pub log_id: String,
    /// The identities that log wrote under before its restarts, as the
    /// primary stated them with the records (`ReadWalResponse.earlier`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub log_earlier: Vec<crate::wal::EarlierLog>,
}

/// Every replica cursor a process keeps.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ReplicaState {
    #[serde(default)]
    pub cursors: Vec<ReplicaCursor>,
}

impl ReplicaState {
    pub fn load(path: &Path) -> Result<Self, String> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("read replica state {}: {error}", path.display()))?;
        toml::from_str(&text)
            .map_err(|error| format!("parse replica state {}: {error}", path.display()))
    }

    pub fn cursor_mut(&mut self, primary: &str, replica: &str) -> &mut ReplicaCursor {
        if let Some(index) = self
            .cursors
            .iter()
            .position(|cursor| cursor.primary == primary && cursor.replica == replica)
        {
            return &mut self.cursors[index];
        }
        self.cursors.push(ReplicaCursor {
            primary: primary.to_string(),
            replica: replica.to_string(),
            ..Default::default()
        });
        self.cursors.last_mut().expect("cursor was just inserted")
    }

    pub fn write(&self, path: &Path) -> Result<(), String> {
        write_toml_atomic(path, self, "replica state")
    }
}

/// A channel to the node at `addr` that gives the node up once `keepalive` says
/// it does not answer.
fn channel(addr: &str, keepalive: crate::http2::Keepalive) -> Result<Channel, String> {
    let endpoint =
        tonic::transport::Endpoint::from_shared(crate::security::process_secure_url(addr))
            .map_err(|error| format!("invalid node address {addr}: {error}"))?
            .tcp_nodelay(true)
            .initial_stream_window_size(crate::H2_STREAM_WINDOW)
            .initial_connection_window_size(crate::H2_CONN_WINDOW);
    let endpoint = crate::security::secure_endpoint(endpoint)?;
    Ok(crate::http2::watching(endpoint, keepalive.timeout))
}

/// A node client on [`channel`], with the message size limits of the cluster.
fn client(
    addr: &str,
    keepalive: crate::http2::Keepalive,
) -> Result<NodeServiceClient<Channel>, String> {
    Ok(NodeServiceClient::new(channel(addr, keepalive)?)
        .max_decoding_message_size(crate::MAX_MESSAGE_BYTES)
        .max_encoding_message_size(crate::MAX_MESSAGE_BYTES))
}

/// A node client whose every call names the shard it is meant for, so that a
/// node of another shard that answers at the address refuses it.
type ShardClient = NodeServiceClient<InterceptedService<Channel, NamesShard>>;

/// [`client`] for `shard`, which `health` came from. Refused when that node
/// is another shard, or does not check the calls it gets.
fn shard_client(
    addr: &str,
    health: &HealthResponse,
    shard: &ShardIdentity,
    keepalive: crate::http2::Keepalive,
) -> Result<ShardClient, String> {
    crate::shard_name::confirm(health.shard.as_ref(), shard)
        .map_err(|error| format!("node {addr}: {error}"))?;
    let names = NamesShard(shard.clone());
    Ok(
        NodeServiceClient::with_interceptor(channel(addr, keepalive)?, names)
            .max_decoding_message_size(crate::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(crate::MAX_MESSAGE_BYTES),
    )
}

/// Name the source's embedding model on a vector batch copied from its log.
/// A receiver checks the model of each vector batch it is sent, and a copy
/// carries the vectors the source took, of the model the source declares.
fn from_source_model(
    mut batch: crate::pb::AddVectorsRequest,
    source: Option<&crate::pb::VectorEmbedding>,
) -> Result<crate::pb::AddVectorsRequest, String> {
    let embedding = source.ok_or_else(|| {
        "the source declares no embedding, so the model of its vectors cannot be named to \
         the receiver"
            .to_string()
    })?;
    batch.embedding_model = embedding.model.clone();
    Ok(batch)
}

pub(crate) async fn health_of(
    addr: &str,
    what: &str,
    keepalive: crate::http2::Keepalive,
) -> Result<HealthResponse, String> {
    let mut node = client(addr, keepalive)?;
    let health = node.health(HealthRequest {});
    let what = format!("{what} health {addr}");
    Ok(crate::http2::within(keepalive, &what, health)
        .await?
        .into_inner())
}

/// A write that brings a replica what its primary has logged, in the turn of
/// the copy's catch-up ([`FOLLOW_TURN_METADATA`]) when it has one.
fn to_replica<T>(write: T, turn: Option<u64>) -> tonic::Request<T> {
    let mut request = tonic::Request::new(write);
    mark_replica(&mut request, turn);
    request
}

/// Mark `request` as [`to_replica`] does.
fn mark_replica<T>(request: &mut tonic::Request<T>, turn: Option<u64>) {
    let says_so = tonic::metadata::MetadataValue::from_static("1");
    let metadata = request.metadata_mut();
    metadata.insert(REPLICA_WRITE_METADATA, says_so);
    if let Some(turn) = turn {
        metadata.insert(FOLLOW_TURN_METADATA, turn.into());
    }
}

/// A one-row append stream carrying the row's stable routing key.
fn keyed_request<T>(
    row: T,
    key: &[u8],
) -> Result<tonic::Request<tokio_stream::Iter<std::array::IntoIter<T, 1>>>, String> {
    let mut request = tonic::Request::new(tokio_stream::iter([row]));
    let encoded = encode_stable_keys(std::slice::from_ref(&key.to_vec()))?;
    request.metadata_mut().insert_bin(
        STABLE_KEYS_METADATA,
        tonic::metadata::MetadataValue::from_bytes(&encoded),
    );
    Ok(request)
}

/// The live reshard tail sends each row to a child as fresh ingest, so a
/// logged derived row has no contract there: carrying its values would need
/// the child's tip in a WAL replay stream, which the tail does not track
/// per row. The check runs before the row is sent, and a refusal ends the
/// tail without advancing its cursor.
fn require_fresh_ingest_replay(document: &crate::pb::AddDocumentsRequest) -> Result<(), String> {
    if !document.derived_fingerprint.is_empty() {
        return Err(
            "the live reshard tail sends fresh ingest and cannot carry logged derived values"
                .to_string(),
        );
    }
    Ok(())
}

/// Vector row `offset` of a logged batch, with its retained payload.
fn vector_row(
    batch: &crate::pb::AddVectorsRequest,
    offset: usize,
    vector: &[f32],
) -> crate::pb::AddVectorsRequest {
    crate::pb::AddVectorsRequest {
        materialized_rows: batch
            .materialized_rows
            .get(offset)
            .cloned()
            .into_iter()
            .collect(),
        vectors: vector.to_vec(),
        dim: batch.dim,
        source_spans: batch
            .source_spans
            .get(offset)
            .cloned()
            .into_iter()
            .collect(),
        embedding_model: String::new(),
        first_row: None,
    }
}
