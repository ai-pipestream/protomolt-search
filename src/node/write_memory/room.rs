//! Making room under a [`WriteMemory`]: which tail is written out, which
//! writes wait, and which are refused.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Weak};

use tokio::time::timeout;
use tonic::Status;

use super::{lock, WriteMemory};
use crate::node::storage::{RowPart, TailSeal, TailSealer};
use crate::node::NodeServiceImpl;

/// How long a write at the limit waits for vectors to land on any shard
/// before it takes the documents without them for stuck.
const VECTORS_STALLED: std::time::Duration = std::time::Duration::from_secs(5);

/// What a write may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::node) enum Room {
    /// Under the limit.
    Free,
    /// At the limit because of what open streams have in flight. Applying
    /// it frees it, and turns it into rows that can be written out, so a
    /// stream applies what it holds and takes nothing more meanwhile. A
    /// document larger than the whole limit gets in this way.
    Apply,
}

/// How a look for a tail to write out ended.
enum Look {
    Sealed,
    /// The tails that can be written out hold this many bytes, too few to
    /// be worth a segment.
    TooLittle(u64),
    Failed(Status),
}

impl WriteMemory {
    fn shards(&self) -> Vec<Arc<TailSealer>> {
        let shards = lock(&self.shared.shards);
        shards.iter().filter_map(Weak::upgrade).collect()
    }

    /// Write out the largest tail that can be. A shard with a seal or a
    /// cutover under way is waited for last, or not at all when this looks
    /// `ahead` of the limit: it can take long, and the looks of every shard
    /// queue behind this one. Blocking.
    fn seal_largest(&self, ahead: bool) -> Look {
        let mut tails: Vec<(u64, Arc<TailSealer>)> = self
            .shards()
            .into_iter()
            .filter(|shard| !(ahead && shard.is_sealing()))
            .filter_map(|shard| shard.sealable_bytes().map(|bytes| (bytes, shard)))
            .collect();
        let sealable: u64 = tails.iter().map(|(bytes, _)| bytes).sum();
        if tails.is_empty() || sealable < self.shared.limit / 4 {
            return Look::TooLittle(sealable);
        }
        let share = self.share();
        tails.sort_by_cached_key(|(bytes, shard)| {
            let last = *bytes < share || shard.is_sealing();
            (last, std::cmp::Reverse(*bytes))
        });
        let mut failure = None;
        for (_, shard) in tails {
            match shard.seal_tail_with(TailSeal::Deferred) {
                Ok(true) => {
                    self.shared.early_seals.fetch_add(1, Relaxed);
                    return Look::Sealed;
                }
                // Someone else sealed it since it was listed.
                Ok(false) => {}
                Err(status) => {
                    eprintln!("write memory: cannot write out {}: {status}", shard.name());
                    failure = Some(status);
                }
            }
        }
        failure.map_or(Look::Sealed, Look::Failed)
    }

    /// Past half of the limit, write the largest tail out while writes go
    /// on, so that they reach the limit only when they outrun the disk.
    fn seal_ahead(&self, held: u64) {
        let shared = &self.shared;
        if held <= shared.limit / 2 {
            shared.look_again_at.store(0, Relaxed);
            return;
        }
        if held < shared.look_again_at.load(Relaxed) {
            return;
        }
        let Ok(turn) = Arc::clone(&shared.making_room).try_lock_owned() else {
            return;
        };
        let memory = self.clone();
        tokio::task::spawn_blocking(move || {
            let next = match memory.seal_largest(true) {
                Look::Sealed => 0,
                _ => held + memory.shared.limit / 16,
            };
            memory.shared.look_again_at.store(next, Relaxed);
            drop(turn);
        });
    }

    /// Wait until a write may go on, or refuse it.
    pub(super) async fn room(&self) -> Result<Room, Status> {
        let shared = &self.shared;
        let held = shared.held();
        if held <= shared.limit {
            self.seal_ahead(held);
            return Ok(Room::Free);
        }
        let mut stalled = false;
        loop {
            // Listening before the look, so that no landing goes unseen.
            let landed = shared.landed.notified();
            tokio::pin!(landed);
            landed.as_mut().enable();
            let turn = Arc::clone(&shared.making_room).lock_owned().await;
            if shared.held() <= shared.limit {
                return Ok(Room::Free);
            }
            let memory = self.clone();
            let look = tokio::task::spawn_blocking(move || {
                let _turn = turn;
                memory.seal_largest(false)
            })
            .await
            .map_err(|e| Status::internal(format!("seal task failed: {e}")))?;
            let sealable = match look {
                Look::Sealed => continue,
                Look::TooLittle(sealable) => sealable,
                Look::Failed(status) => return Err(self.refuse(&status.to_string())),
            };
            let copied = shared.copied.load(Relaxed);
            let stuck = shared
                .unsealed
                .load(Relaxed)
                .saturating_sub(sealable + copied);
            if stuck < shared.limit / 2 {
                return Ok(Room::Apply);
            }
            if !stalled && self.awaits_vectors() {
                stalled = timeout(VECTORS_STALLED, landed).await.is_err();
                continue;
            }
            return Err(self.refuse(&self.why_stuck(stuck)));
        }
    }

    /// Why `stuck` bytes of rows cannot be written out, and what helps.
    fn why_stuck(&self, stuck: u64) -> String {
        let coming_back: Vec<(u64, u64)> = self
            .shards()
            .iter()
            .filter_map(|shard| shard.coming_back())
            .collect();
        let rows: u64 = coming_back.iter().map(|(rows, _)| rows).sum();
        let bytes: u64 = coming_back.iter().map(|(_, bytes)| bytes).sum();
        let mut reasons = Vec::new();
        if rows > 0 {
            reasons.push(format!(
                "after the last start, {} of its shards still take back {rows} rows from their \
                 logs, and a shard can write none of its rows out before they all are back. \
                 Send the write again then, or raise the limit",
                coming_back.len()
            ));
        }
        let others = stuck.saturating_sub(bytes);
        if rows == 0 || others >= self.shared.limit / 2 {
            reasons.push(format!(
                "{others} bytes of them cannot be written out: documents wait for the vectors \
                 of the same rows, and a shard with no index path, or with vectors and no \
                 documents, keeps its rows in memory. Send those vectors, delete the documents \
                 if none are to come, give it an index path, or raise the limit"
            ));
        }
        reasons.join(". Also, ")
    }

    /// Say that the rows a start took back from the log are past the limit.
    pub(in crate::node) fn report_past_limit(&self) {
        let (held, limit) = (self.shared.held(), self.shared.limit);
        if held > limit {
            eprintln!(
                "write memory: with the rows from the log this node holds {held} bytes of rows \
                 that are in no segment yet, past its limit of {limit} (--write-memory-bytes). \
                 The next write first has them written out"
            );
        }
    }

    /// The least of a tail worth writing out by itself.
    fn share(&self) -> u64 {
        self.shared.limit / 4 / self.shards().len().max(1) as u64
    }

    /// Whether a shard holds documents it can write out once their vectors
    /// are there.
    fn awaits_vectors(&self) -> bool {
        let shards = self.shards();
        shards.iter().any(|shard| shard.awaits_vectors())
    }

    /// Vectors landed on `shard`. Past half of the limit, its tail is
    /// written out now if that completed it: the next document would make it
    /// wait for vectors again, and with every shard taking documents and
    /// vectors in turn there would never be a complete tail to write out.
    /// A tail under its share of a quarter of the limit is left to grow. While
    /// the shard has a seal under way, this waits for it here, where the tail
    /// is complete: past the limit in the middle of a block, no tail could be
    /// written out. Blocking.
    pub(in crate::node) fn vectors_landed(&self, shard: &Arc<TailSealer>) {
        let shared = &self.shared;
        if shared.held() > shared.limit / 2 {
            let share = self.share();
            if shard.sealable_bytes().is_some_and(|bytes| bytes >= share) {
                let sealed = seal_complete(shard);
                shared.early_seals.fetch_add(u64::from(sealed), Relaxed);
            }
        }
        shared.landed.notify_waiters();
    }

    fn refuse(&self, reason: &str) -> Status {
        self.shared.refused.fetch_add(1, Relaxed);
        Status::resource_exhausted(format!(
            "this node holds {} bytes of rows that are in no segment yet, past its limit of {} \
             (--write-memory-bytes), and cannot make room: {reason}. The rows applied before \
             this one stay",
            self.shared.held(),
            self.shared.limit,
        ))
    }
}

/// Write out a tail its vectors completed; whether there was one still. The
/// vectors are in, so a failure is for the next write past the limit to
/// report.
fn seal_complete(shard: &TailSealer) -> bool {
    shard
        .seal_tail_with(TailSeal::Deferred)
        .unwrap_or_else(|status| {
            eprintln!("write memory: cannot write out {}: {status}", shard.name());
            false
        })
}

impl NodeServiceImpl {
    /// Whether a compaction whose copy of new rows takes `bytes` writes it
    /// out now: the copies of all the shards in compaction have reached a
    /// quarter of the limit, and this one is worth a segment.
    pub(crate) fn copy_is_due(&self, bytes: u64) -> bool {
        let memory = &self.config.write_memory;
        let copied = memory.shared.copied.load(Relaxed);
        copied >= memory.shared.limit / 4 && bytes >= memory.share()
    }

    /// How much of the log a compaction reads before it applies what it read:
    /// a small part of the write memory limit, and a few megabytes at most.
    pub(crate) fn replay_bytes(&self) -> u64 {
        (self.config.write_memory.shared.limit / 32).clamp(1, 4 << 20)
    }

    /// Called before a write that adds rows: wait while the node is at its
    /// write memory limit and a tail can be written out, and refuse the
    /// write when none can.
    pub(in crate::node) async fn write_room(&self) -> Result<Room, Status> {
        self.config.write_memory.room().await
    }

    /// [`Self::write_room`] for a document. When the last row of a tail with
    /// documents is a vector alone, the tail can be written out only once a
    /// whole row follows, so the document of that row always gets in, and
    /// then its vector does. So does one that the shard takes back from its
    /// own log: none of its rows can be written out before they all are back.
    pub(in crate::node) async fn document_room(&self) -> Result<Room, Status> {
        if self.restores_rows {
            return Ok(Room::Free);
        }
        let shared = &self.config.write_memory.shared;
        if shared.held() > shared.limit && self.awaited_part() == Some(RowPart::Document) {
            return Ok(Room::Apply);
        }
        self.write_room().await
    }
}
