//! Making room under a [`WriteMemory`]: which tail is written out, which
//! writes wait, and which are refused.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Weak};

use tokio::time::timeout;
use tonic::Status;

use super::{lock, WriteMemory};
use crate::node::storage::{TailSeal, TailSealer};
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

    /// Write out the largest tail that can be. Blocking.
    fn seal_largest(&self) -> Look {
        let mut tails: Vec<(u64, Arc<TailSealer>)> = self
            .shards()
            .into_iter()
            .filter_map(|shard| shard.sealable_bytes().map(|bytes| (bytes, shard)))
            .collect();
        let sealable: u64 = tails.iter().map(|(bytes, _)| bytes).sum();
        if tails.is_empty() || sealable < self.shared.limit / 4 {
            return Look::TooLittle(sealable);
        }
        tails.sort_by_key(|(bytes, _)| std::cmp::Reverse(*bytes));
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
            let next = match memory.seal_largest() {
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
                memory.seal_largest()
            })
            .await
            .map_err(|e| Status::internal(format!("seal task failed: {e}")))?;
            let sealable = match look {
                Look::Sealed => continue,
                Look::TooLittle(sealable) => sealable,
                Look::Failed(status) => return Err(self.refuse(&status.to_string())),
            };
            let stuck = shared.unsealed.load(Relaxed).saturating_sub(sealable);
            if stuck < shared.limit / 2 {
                return Ok(Room::Apply);
            }
            if !stalled && self.awaits_vectors() {
                stalled = timeout(VECTORS_STALLED, landed).await.is_err();
                continue;
            }
            return Err(self.refuse(&format!(
                "{stuck} bytes of them cannot be written out: documents wait for the vectors \
                 of the same rows, and a shard with no index path keeps its rows in memory. \
                 Send those vectors, give the shard an index path, or raise the limit"
            )));
        }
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
    /// A tail under its share of a quarter of the limit is left to grow.
    /// Blocking.
    pub(in crate::node) fn vectors_landed(&self, shard: &TailSealer) {
        let shared = &self.shared;
        if shared.held() > shared.limit / 2 {
            let share = shared.limit / 4 / self.shards().len().max(1) as u64;
            if shard.sealable_bytes().is_some_and(|bytes| bytes >= share) {
                match shard.seal_tail_with(TailSeal::Deferred) {
                    Ok(sealed) => {
                        shared.early_seals.fetch_add(u64::from(sealed), Relaxed);
                    }
                    // The vectors are in; a write past the limit reports it.
                    Err(status) => {
                        eprintln!("write memory: cannot write out {}: {status}", shard.name());
                    }
                }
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

impl NodeServiceImpl {
    /// Called before a write that adds rows: wait while the node is at its
    /// write memory limit and a tail can be written out, and refuse the
    /// write when none can.
    pub(in crate::node) async fn write_room(&self) -> Result<Room, Status> {
        self.config.write_memory.room().await
    }
}
