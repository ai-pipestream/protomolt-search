//! One replica brought to its primary's durable WAL high watermark.

use std::sync::Arc;

use crate::pb::wal::{wal_record, WalRecord};
use crate::pb::{
    CommitReplacementsRequest, DeleteDocumentsRequest, FlushRequest, HealthRequest, HealthResponse,
    ReadWalRequest, ReadWalResponse, ShardIdentity,
};
use prost::Message;

use super::batch::Held;
use super::binding::apply_logged_binding;
use super::progress::{Filled, RoundProgress};
use super::{health_of, shard_client, to_replica, ReplicaCursor, ShardClient};

/// The primary's counts at the end of the exported prefix.
struct PrefixHealth {
    vectors: u64,
    documents: u64,
    live: u64,
    deleted: u64,
    scoring: String,
    slot_offset: u64,
    /// The log the prefix ends in.
    log_id: String,
    /// The identities that log wrote under before its restarts.
    earlier: Vec<crate::wal::EarlierLog>,
}

impl PrefixHealth {
    fn of(frame: ReadWalResponse) -> Self {
        Self {
            vectors: frame.num_vectors,
            documents: frame.document_slots,
            live: frame.live_docs,
            deleted: frame.deleted_docs,
            scoring: frame.scoring_fingerprint,
            slot_offset: frame.slot_offset,
            log_id: frame.log_id,
            earlier: (frame.earlier.into_iter())
                .map(|it| crate::wal::EarlierLog {
                    log_id: it.log_id,
                    end_clock: it.end_clock,
                })
                .collect(),
        }
    }
}

/// The replica a catch-up writes to, with its append tips as they move.
/// The tips count every admitted row, held or sent.
pub(super) struct ReplicaWriter {
    pub(super) client: ShardClient,
    pub(super) target: HealthResponse,
    /// The embedding the primary declares, named on each vector batch.
    pub(super) source_embedding: Option<crate::pb::VectorEmbedding>,
    /// An earlier attempt may have applied a record but failed before
    /// flushing or acknowledging it. In-memory tips and already_bound do
    /// not prove durability, so retries must cross the flush boundary too.
    requires_flush: bool,
    /// Admitted append records waiting to share streams.
    pub(super) held: Held,
    /// Whether the replica may hold a document of this catch-up that is not
    /// in a segment yet.
    pub(super) unsealed_documents: bool,
    /// The turn of the copy that this catch-up writes in, sent with each
    /// write ([`super::to_replica`]); `None` for a copy no control plane placed.
    pub(super) turn: Option<u64>,
    /// How far this catch-up has got, for a copy that says so.
    pub(super) progress: Option<Arc<RoundProgress>>,
}

/// The health of the primary, whose log is still the one that `cursor` is
/// in, and the identity of that log ([`followed_log`]).
async fn followed(
    cursor: &ReplicaCursor,
    keepalive: crate::http2::Keepalive,
) -> Result<(HealthResponse, String), String> {
    let source = health_of(&cursor.primary, "primary", keepalive).await?;
    if !source.wal_clocked {
        return Err(format!(
            "primary {} has no fully clocked WAL generation",
            cursor.primary
        ));
    }
    let generation = source.wal_generation;
    if cursor.clock != 0 && cursor.wal_generation != generation {
        return Err(format!(
            "primary WAL rotated from generation {} to {generation}; install the new base snapshot before resuming replica catch-up",
            cursor.wal_generation
        ));
    }
    let log_id = followed_log(cursor, &source)?;
    Ok((source, log_id))
}

/// The shard the primary states: a replica has to be that one.
fn shard_of(source: &HealthResponse) -> ShardIdentity {
    ShardIdentity {
        collection: source.collection.clone(),
        slot_offset: source.slot_offset,
    }
}

/// The frames of a primary's `ReadWal`, each given up once it is later than
/// the keepalive's timeout. A primary whose connection answers pings while
/// its handler is stuck sends none.
struct Frames {
    stream: tonic::Streaming<ReadWalResponse>,
    keepalive: crate::http2::Keepalive,
}

impl Frames {
    async fn next(&mut self) -> Result<Option<ReadWalResponse>, String> {
        let next = self.stream.message();
        crate::http2::within(self.keepalive, "stream primary WAL", next).await
    }
}

/// The records of the primary's log `log_id` after `cursor`.
async fn read_after(
    primary: &mut ShardClient,
    cursor: &ReplicaCursor,
    (generation, log_id): (u64, String),
    keepalive: crate::http2::Keepalive,
) -> Result<Frames, String> {
    let after_clock = if cursor.wal_generation == generation {
        cursor.clock
    } else {
        0
    };
    let request = ReadWalRequest {
        generation,
        after_clock,
        log_id,
    };
    // The primary reads all of the log after the cursor before it answers, so
    // the start has no limit of its own: a primary that does not answer pings is
    // given up by the keepalive. Each frame after that comes from what it read
    // (issue 356).
    let stream = primary
        .read_wal(request)
        .await
        .map_err(|error| format!("read primary WAL: {error}"))?;
    Ok(Frames {
        stream: stream.into_inner(),
        keepalive,
    })
}

/// Whether the primary's log has a change after `cursor`: any record but the
/// mark of a flush. Nothing is written.
///
/// The feed ends with the last whole row. A document that still waits for its vector
/// is not in it, nor is what came after that, such as a delete. The log goes on beyond
/// the feed then.
pub async fn is_behind(cursor: &ReplicaCursor) -> Result<bool, String> {
    is_behind_within(cursor, Default::default()).await
}

/// [`is_behind`], giving the primary up once `keepalive` says it does not
/// answer.
pub async fn is_behind_within(
    cursor: &ReplicaCursor,
    keepalive: crate::http2::Keepalive,
) -> Result<bool, String> {
    let (source, log_id) = followed(cursor, keepalive).await?;
    let shard = shard_of(&source);
    let mut primary = shard_client(&cursor.primary, &source, &shard, keepalive)?;
    let log = (source.wal_generation, log_id);
    let mut stream = read_after(&mut primary, cursor, log, keepalive).await?;
    let mut fed_through = None;
    while let Some(frame) = stream.next().await? {
        if frame.completed {
            fed_through = Some(frame.high_watermark);
            continue;
        }
        let record = WalRecord::decode(frame.record.as_slice())
            .map_err(|error| format!("decode WAL record: {error}"))?;
        if !matches!(record.op, Some(wal_record::Op::Flush(_))) {
            return Ok(true);
        }
    }
    match fed_through {
        Some(clock) => Ok(source.wal_high_watermark > clock),
        None => Err("primary WAL stream ended without completion".to_string()),
    }
}

/// Bring one replica to the primary's current durable WAL high watermark.
pub async fn sync_once(cursor: &ReplicaCursor) -> Result<ReplicaCursor, String> {
    sync_once_within(cursor, Default::default(), None).await
}

/// [`sync_once`], giving the primary up once `keepalive` says it does not
/// answer, into a copy that follows in `turn` ([`HealthResponse::follow_turn`])
/// when a control plane placed it. The copy refuses each write of the round
/// once its role has changed, and the round fails before it moves the cursor.
pub async fn sync_once_within(
    cursor: &ReplicaCursor,
    keepalive: crate::http2::Keepalive,
    turn: Option<u64>,
) -> Result<ReplicaCursor, String> {
    sync_round(cursor, keepalive, turn, None).await
}

/// [`sync_once_within`], with `progress` to say how far it has got when it is cut off.
pub(crate) async fn sync_round(
    cursor: &ReplicaCursor,
    keepalive: crate::http2::Keepalive,
    turn: Option<u64>,
    progress: Option<Arc<RoundProgress>>,
) -> Result<ReplicaCursor, String> {
    let (source, log_id) = followed(cursor, keepalive).await?;
    let generation = source.wal_generation;
    let target = health_of(&cursor.replica, "replica", keepalive).await?;
    // Its counts are read with its turn, so they are those of the copy that
    // this round writes to.
    if let Some(turn) = turn.filter(|turn| *turn != target.follow_turn) {
        return Err(format!(
            "the copy {} follows in turn {} now, not in turn {turn} of this catch-up: its role \
             changed since the round began",
            cursor.replica, target.follow_turn
        ));
    }
    if let Some(progress) = &progress {
        progress.follows(&source, Filled::of(&target));
    }
    let shard = shard_of(&source);
    let mut primary = shard_client(&cursor.primary, &source, &shard, keepalive)?;
    let replica = shard_client(&cursor.replica, &target, &shard, keepalive)?;
    let stream = read_after(&mut primary, cursor, (generation, log_id), keepalive).await?;
    let mut writer = ReplicaWriter {
        client: replica,
        target,
        source_embedding: source.vector_embedding.clone(),
        requires_flush: false,
        held: Held::default(),
        unsealed_documents: false,
        turn,
        progress,
    };
    let (high_watermark, prefix) = writer
        .apply_stream(stream, generation, cursor.clock)
        .await?;
    if prefix.slot_offset != source.slot_offset {
        return Err("WAL prefix slot offset differs from primary health".to_string());
    }
    writer.flush_and_verify(&prefix).await?;
    Ok(ReplicaCursor {
        primary: cursor.primary.clone(),
        replica: cursor.replica.clone(),
        wal_generation: generation,
        clock: high_watermark,
        log_id: prefix.log_id,
        log_earlier: prefix.earlier,
    })
}

/// The log the cursor's clock is in, for the primary to check against its
/// own: after a promotion, after the primary's node is replaced under the
/// same address and after its folder is restored from a backup, the live
/// log's clocks number other records and `ReadWal` refuses the position.
fn followed_log(cursor: &ReplicaCursor, source: &HealthResponse) -> Result<String, String> {
    if !cursor.log_id.is_empty() {
        return Ok(cursor.log_id.clone());
    }
    if cursor.clock == 0 {
        return Ok(source.wal_log_id.clone());
    }
    Err(format!(
        "the replica cursor at clock {} names no log: it was written before log identities; \
         install a new base snapshot from {}",
        cursor.clock, cursor.primary
    ))
}

impl ReplicaWriter {
    /// Apply every record of the stream; returns the high watermark and
    /// the prefix health the completion frame carried.
    async fn apply_stream(
        &mut self,
        mut stream: Frames,
        generation: u64,
        mut high_watermark: u64,
    ) -> Result<(u64, PrefixHealth), String> {
        let mut prefix = None;
        while let Some(frame) = stream.next().await? {
            if frame.generation != generation {
                return Err("primary changed WAL generation inside one catch-up stream".to_string());
            }
            high_watermark = frame.high_watermark;
            if frame.completed {
                if !frame.record.is_empty() {
                    return Err("WAL completion frame carries record bytes".to_string());
                }
                prefix = Some(PrefixHealth::of(frame));
                continue;
            }
            if prefix.is_some() {
                return Err("WAL record arrived after completion".to_string());
            }
            let record = WalRecord::decode(frame.record.as_slice())
                .map_err(|error| format!("decode WAL record: {error}"))?;
            if let Some(progress) = &self.progress {
                progress.reads(&record);
            }
            self.apply(record).await?;
        }
        let Some(prefix) = prefix else {
            return Err("primary WAL stream ended without completion".to_string());
        };
        self.send_held().await?;
        Ok((high_watermark, prefix))
    }

    async fn apply(&mut self, record: WalRecord) -> Result<(), String> {
        self.requires_flush |= matches!(
            record.op.as_ref(),
            Some(
                wal_record::Op::AddVectors(_)
                    | wal_record::Op::AddDocuments(_)
                    | wal_record::Op::DeleteDocument(_)
                    | wal_record::Op::Replacement(_)
                    | wal_record::Op::Bind(_)
            )
        );
        // A held append run must land before any record that is not an
        // append, so the replica applies the source's order.
        let goes_alone = matches!(
            record.op.as_ref(),
            Some(
                wal_record::Op::DeleteDocument(_)
                    | wal_record::Op::Replacement(_)
                    | wal_record::Op::Bind(_)
            )
        );
        if goes_alone {
            self.send_held().await?;
        }
        self.apply_op(record.op).await?;
        if let Some(progress) = self.progress.as_ref().filter(|_| goes_alone) {
            progress.has_all();
        }
        Ok(())
    }

    async fn apply_op(&mut self, op: Option<wal_record::Op>) -> Result<(), String> {
        match op {
            Some(wal_record::Op::AddVectors(add)) => self.apply_vectors(add).await,
            Some(wal_record::Op::AddDocuments(add)) => self.apply_documents(add).await,
            Some(wal_record::Op::DeleteDocument(delete)) => {
                let request = DeleteDocumentsRequest {
                    expected_wal_generation: None,
                    doc_ids: vec![delete.doc_id],
                };
                self.client
                    .delete_documents(to_replica(request, self.turn))
                    .await
                    .map_err(|error| format!("replicate delete: {error}"))?;
                Ok(())
            }
            Some(wal_record::Op::Replacement(replacement)) => {
                let request = CommitReplacementsRequest {
                    expected_wal_generation: None,
                    replacements: vec![crate::pb::Replacement {
                        old_doc_id: replacement.old_doc_id,
                        new_doc_id: replacement.new_doc_id,
                    }],
                };
                self.client
                    .commit_replacements(to_replica(request, self.turn))
                    .await
                    .map_err(|error| format!("replicate replacement: {error}"))?;
                Ok(())
            }
            Some(wal_record::Op::Snapshot(snapshot)) => Err(format!(
                "source WAL contains snapshot marker from generation {}; install its base image before catch-up",
                snapshot.source_generation
            )),
            Some(wal_record::Op::Bind(binding)) => {
                apply_logged_binding(&mut self.client, &binding, ("replica", self.turn)).await
            }
            Some(wal_record::Op::Flush(_) | wal_record::Op::WriteCall(_)) | None => Ok(()),
        }
    }

    /// Seal every row that was sent. A copy whose turn is not this
    /// catch-up's refuses it, and the round ends before its cursor is written.
    pub(super) async fn flush(&mut self) -> Result<(), String> {
        let flushed = self
            .client
            .flush(to_replica(FlushRequest {}, self.turn))
            .await
            .map_err(|error| format!("flush replica: {error}"))?
            .into_inner();
        if !flushed.written {
            return Err("replica did not persist the WAL prefix (Flush.written=false)".into());
        }
        self.unsealed_documents = false;
        Ok(())
    }

    /// Persist what was applied, then hold the replica's counts and
    /// scoring fingerprint to the primary's prefix.
    async fn flush_and_verify(&mut self, prefix: &PrefixHealth) -> Result<(), String> {
        if self.requires_flush {
            self.flush().await?;
        }
        let verified = self
            .client
            .health(HealthRequest {})
            .await
            .map_err(|error| format!("verify replica: {error}"))?
            .into_inner();
        for (name, expected, actual) in [
            ("vectors", prefix.vectors, verified.num_vectors),
            ("documents", prefix.documents, verified.document_slots),
            ("live rows", prefix.live, verified.live_docs),
            ("deleted rows", prefix.deleted, verified.deleted_docs),
        ] {
            if expected != actual {
                return Err(format!(
                    "replica verification failed for {name}: primary {expected}, replica {actual}"
                ));
            }
        }
        if prefix.scoring != verified.scoring_fingerprint {
            return Err("replica scoring fingerprint differs from primary".to_string());
        }
        Ok(())
    }
}
