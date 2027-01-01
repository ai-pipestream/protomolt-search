//! Whether the rows of a copy are still those that it noted its place with.
//!
//! A copy notes up to where it has read its source's log (`PlacedShard::cursor_clock`).
//! That is true of the rows it has then. An operator can replace them without the agent:
//! a backup restored onto the copy, or its files put back from one. The note would stay,
//! and a copy with fewer rows would claim every record up to it.
//!
//! So the note also says where the copy's own log stood. Its rows are still those, or
//! more, as long as its log has every record up to there. An image from outside begins
//! another log, and older files bring one that ends before.

use serde::{Deserialize, Serialize};

use crate::node::NodeServiceImpl;
use crate::pb::node_service_server::NodeService;
use crate::pb::{HealthRequest, HealthResponse, LogPosition};
use crate::snapshot_repository::RepositoryManifest;

use super::state::PlacedShard;

/// The whole rows of a copy, and how far the records that it read fill it. A compaction
/// of the copy, which drops rows, starts another generation of its own log, and the
/// numbers of two generations say nothing about each other.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct HeldAtCursor {
    pub generation: u64,
    pub whole_rows: u64,
    /// Nothing in a note from before this was counted, which shows none past it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled: Option<Filled>,
}

/// What a copy has past the place that it states, from a round of its catch-up that was
/// cut off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct PastCursor {
    pub(super) whole_rows: u64,
    pub(super) parts: u64,
}

impl HeldAtCursor {
    pub(super) fn of(health: &HealthResponse) -> Self {
        let filled = Filled::of(health);
        Self {
            generation: health.wal_generation,
            whole_rows: match filled.vectors {
                0 => filled.documents,
                vectors => vectors.min(filled.documents),
            },
            filled: Some(filled),
        }
    }
}

impl PlacedShard {
    /// What the copy, which is as `health` says, has past the cursor.
    pub(super) fn past_cursor(&self, health: &HealthResponse) -> PastCursor {
        let now = HeldAtCursor::of(health);
        let then = self.held_at_cursor.filter(|_| !self.leads);
        let then = then.filter(|then| then.generation == now.generation);
        then.map_or(PastCursor::default(), |then| PastCursor {
            whole_rows: now.whole_rows.saturating_sub(then.whole_rows),
            parts: match (now.filled, then.filled) {
                (Some(now), Some(then)) => now.parts().saturating_sub(then.parts()),
                _ => 0,
            },
        })
    }
}

/// How far the slots of a copy are filled, and how many deletes it has. Within one log
/// each record with data makes one of the three greater.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Filled {
    pub documents: u64,
    pub vectors: u64,
    pub deletes: u64,
}

impl Filled {
    fn of(health: &HealthResponse) -> Self {
        Self {
            documents: health.document_slots,
            vectors: health.num_vectors,
            deletes: health.deleted_docs,
        }
    }

    /// The parts that records brought: each document, each vector and each delete is one.
    fn parts(&self) -> u64 {
        self.documents + self.vectors + self.deletes
    }

    fn has_all_of(&self, other: &Self) -> bool {
        self.documents >= other.documents
            && self.vectors >= other.vectors
            && self.deletes >= other.deletes
    }
}

/// Where a copy's own log stands.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OwnLog {
    pub generation: u64,
    /// Empty for a copy that writes no log.
    pub log_id: String,
    pub clock: u64,
}

/// What a copy holds, to be noted with its place.
pub(super) struct Held {
    pub(super) counts: HeldAtCursor,
    pub(super) own_log: OwnLog,
}

impl Held {
    pub(super) fn of(health: &HealthResponse) -> Self {
        let own_log = match health.wal_clocked {
            true => OwnLog {
                generation: health.wal_generation,
                log_id: health.wal_log_id.clone(),
                clock: health.wal_high_watermark,
            },
            false => OwnLog::default(),
        };
        Self {
            counts: HeldAtCursor::of(health),
            own_log,
        }
    }

    /// What a copy holds that took the image of `manifest` and is as `health` says now. A
    /// backup can have come over the image since. The copy's own log names the log of the
    /// image as read up to there, and the backup's doesn't. Without a log, only fewer rows
    /// than the image has show it.
    pub(super) fn of_image(health: &HealthResponse, manifest: &RepositoryManifest) -> Self {
        let mut held = Self::of(health);
        if health.wal_clocked {
            held.own_log = OwnLog {
                generation: manifest.wal_generation,
                log_id: manifest.wal_log_id.clone(),
                clock: manifest.wal_high_watermark,
            };
        }
        if let Some(filled) = &mut held.counts.filled {
            filled.documents = filled.documents.max(manifest.document_rows);
            // The image counts a row without a vector as well.
            if health.holds_vectors {
                filled.vectors = filled.vectors.max(manifest.vector_rows);
            }
        }
        held
    }
}

/// How the copy of `shard_id` that `node` serves is now.
pub(super) async fn health_here(
    shard_id: &str,
    node: &NodeServiceImpl,
) -> Result<HealthResponse, String> {
    let health = node.health(tonic::Request::new(HealthRequest {})).await;
    let health = health.map_err(|e| format!("health of shard {shard_id:?}: {e}"))?;
    Ok(health.into_inner())
}

/// Where the log stands that the shard of `health` writes, with the logs that it has the
/// records of.
pub(super) fn end_of_its_log(health: &HealthResponse) -> LogPosition {
    LogPosition {
        wal_generation: health.wal_generation,
        clock: health.wal_high_watermark,
        log_id: health.wal_log_id.clone(),
        made_from: health.wal_made_from.clone(),
        earlier: health.wal_earlier_logs.clone(),
        took_in: health.wal_took_in.clone(),
    }
}

impl PlacedShard {
    /// Note what the copy holds at the cursor.
    pub(super) fn holds(&mut self, held: Held) {
        self.held_at_cursor = Some(held.counts);
        self.own_log_at_cursor = Some(held.own_log);
    }

    /// Whether the copy, which is as `health` says, has every row that it noted its
    /// cursor with. Without a log on both sides its counts say so, as far as they can. A
    /// note from before the copy's own log was in it is believed.
    pub(super) fn has_its_place(&self, health: &HealthResponse) -> bool {
        let Some(noted) = &self.own_log_at_cursor else {
            return true;
        };
        if noted.log_id.is_empty() || !health.wal_clocked {
            let now = HeldAtCursor::of(health);
            let then = self.held_at_cursor.unwrap_or_default();
            let (now_filled, then_filled) = (now.filled, then.filled.unwrap_or_default());
            let has_parts = now_filled.is_some_and(|now| now.has_all_of(&then_filled));
            return now.whole_rows >= then.whole_rows && has_parts;
        }
        let noted = LogPosition {
            wal_generation: noted.generation,
            clock: noted.clock,
            log_id: noted.log_id.clone(),
            ..Default::default()
        };
        crate::control_plane::has_all_of(&end_of_its_log(health), &noted)
    }

    /// Whether the rows of a copy that follows another were replaced since it noted its
    /// place, so that nobody knows which records they are from.
    pub(super) fn was_put_back(&self, health: &HealthResponse) -> bool {
        self.installed && !self.leads && !self.has_its_place(health)
    }
}
