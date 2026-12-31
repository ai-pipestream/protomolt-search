//! Documents that wait for their vectors: since when, and how a shard goes on once
//! they are deleted.
//!
//! A segment's documents and vectors cover the same rows. So a deleted document that
//! never got its vector gets a stand-in, which no search sees, and the log has it for
//! the copies, splits and compactions that read it. It has no routing key: nothing
//! routes a deleted row.

use std::collections::BTreeSet;
use std::ops::Range;
use std::time::{Duration, SystemTime};

use crate::node::vectors::check_sealed_rows_have_vectors;
use crate::node::*;

#[cfg(test)]
#[path = "waiting_rows_tests.rs"]
mod tests;

/// How long the documents of a client that comes back can plausibly wait. The first
/// write refused after that is worth a line in the node's log.
const LONG: Duration = Duration::from_secs(5 * 60);

/// The wait of the first document without a vector.
#[derive(Clone, Copy)]
struct Wait {
    slot: u64,
    since: SystemTime,
    /// The node's log has a line about it.
    logged: bool,
}

#[derive(Default)]
pub(crate) struct WaitingRows {
    /// Where the documents of a call begin, as far as this process has seen it.
    calls: BTreeSet<u64>,
    first: Option<Wait>,
    /// On a copy: the primary has vectors for the documents that it sends.
    pub(super) vectors_follow: bool,
}

impl WaitingRows {
    /// The next document, at `slot`, is the first one of a call.
    pub(in crate::node) fn begin_call(&mut self, slot: u64) {
        self.calls.insert(slot);
    }

    /// The same rows in the shard that a compaction made of this one, where the first
    /// of them is `slot`.
    pub(crate) fn go_on_at(&mut self, before: &Self, slot: u64) {
        let Some(first) = before.first else {
            return;
        };
        self.first = Some(Wait { slot, ..first });
        let calls = before.calls.range(first.slot..);
        self.calls = calls.map(|call| slot + (call - first.slot)).collect();
    }
}

impl ShardState {
    /// The slot of the first document that has no vector.
    pub(in crate::node) fn waits_from(&self) -> Option<u64> {
        let documents = self.bm25.as_ref()?.next_doc_id();
        let vectors = self.index.as_ref().map_or(0, VectorIndex::len) as u64;
        (u64::from(documents) > vectors).then_some(vectors)
    }

    /// Bring [`WaitingRows`] up to a write or a seal that has just ended.
    pub(in crate::node) fn note_waiting_rows(&mut self) {
        let first = self.waits_from();
        let known = self.waiting.first.filter(|wait| Some(wait.slot) == first);
        self.waiting.first = first.map(|slot| {
            known.unwrap_or_else(|| Wait {
                slot,
                since: SystemTime::now(),
                logged: false,
            })
        });
        // Documents that a segment holds without vectors wait for none any more.
        let unsealed = match self.bm25.as_ref() {
            Some(Bm25Shard::Segmented(shard)) => u64::from(shard.tail_base()),
            _ => 0,
        };
        let first = first.map_or(u64::MAX, |slot| slot.max(unsealed));
        let calls = &mut self.waiting.calls;
        if calls.first().is_some_and(|slot| *slot < first) {
            *calls = calls.split_off(&first);
        }
    }

    /// Since when the first waiting document waits, in milliseconds of Unix time.
    pub(crate) fn waits_since(&self) -> Option<u64> {
        let since = self.waiting.first?.since;
        let since = since.duration_since(SystemTime::UNIX_EPOCH).ok()?;
        u64::try_from(since.as_millis()).ok()
    }

    /// For how long the first waiting document has kept other rows out of the shard.
    /// `None` where none does: a shard without vectors takes documents all the time.
    fn held_up_for(&self, now: SystemTime) -> Option<Duration> {
        let first = self.waiting.first?;
        if self.holds_no_vectors() || check_sealed_rows_have_vectors(self).is_err() {
            return None;
        }
        // A clock that was set back says nothing of the time that has passed.
        Some(now.duration_since(first.since).unwrap_or_default())
    }

    /// [`Self::held_up_for`] in whole seconds, 0 where nothing waits.
    pub(in crate::node) fn held_up_seconds(&self) -> u64 {
        let held_up = self.held_up_for(SystemTime::now());
        held_up.map_or(0, |held_up| held_up.as_secs())
    }

    /// How long the wait has been, for the first write that is refused after a long one.
    pub(super) fn first_after_a_long_wait(&mut self, now: SystemTime) -> Option<Duration> {
        let long = self.held_up_for(now).filter(|held_up| *held_up >= LONG)?;
        let first = self.waiting.first.as_mut()?;
        (!std::mem::replace(&mut first.logged, true)).then_some(long)
    }

    /// The slots of the first waiting documents whose calls have nothing left: every
    /// document of theirs is deleted. While one of a call is live, its client can still
    /// bring all the vectors. `end` is where the documents end or where a client says
    /// that its own begin. After a restart nothing else tells the calls apart.
    pub(super) fn deleted_calls_that_wait(&self, end: u64) -> Range<u64> {
        let Some(first) = self.waits_from() else {
            return 0..0;
        };
        let documents = self.bm25.as_ref().map_or(0, Bm25Shard::next_doc_id);
        let end = end.min(u64::from(documents));
        if end <= first {
            return 0..0;
        }
        let ends = self.waiting.calls.range(first + 1..end).copied();
        let mut deleted = first..first;
        for call_end in ends.chain([end]) {
            let mut call = deleted.end..call_end;
            if !call.all(|slot| self.live_docs.is_deleted(slot as usize)) {
                break;
            }
            deleted.end = call_end;
        }
        deleted
    }
}

impl NodeServiceImpl {
    /// End the wait of the documents before the slot `end` whose clients are gone and
    /// that somebody deleted. Their vectors get `width` if the shard has none yet. The
    /// caller holds the shard's one place for streams: a stream of vectors that is under
    /// way would lose its place.
    pub(in crate::node) fn close_deleted_rows(
        &self,
        guard: &mut ShardState,
        end: u64,
        width: Option<usize>,
    ) -> Result<(), Status> {
        let slots = guard.deleted_calls_that_wait(end);
        if slots.is_empty() || check_sealed_rows_have_vectors(guard).is_err() {
            return Ok(());
        }
        let stand_in = self.stand_in_vector(guard, width)?;
        // They do not count for the call that they make room for.
        let call = guard.wal.as_mut().map(WalWriter::next_rows_are_of_nobody);
        for _ in slots {
            self.apply_batch_locked(guard, stand_in.clone(), None)?;
        }
        if let (Some(wal), Some(call)) = (guard.wal.as_mut(), call) {
            wal.next_rows_are_of_the_call(call);
        }
        Ok(())
    }

    /// [`Self::close_deleted_rows`] beside whatever goes on. A stream that is under way
    /// leaves it to the next write or flush. On a shard without vectors none may ever
    /// come, so only one that comes ends the wait there.
    pub(in crate::node) fn close_deleted_rows_between_streams(&self) -> Result<(), Status> {
        let Ok(_ingest) = self.claim_ingest() else {
            return Ok(());
        };
        let mut guard = self.write_in_stream()?;
        if guard.holds_no_vectors() {
            return Ok(());
        }
        self.close_deleted_rows(&mut guard, u64::MAX, None)
    }

    /// A vector of the width that the shard's own come in, or of `width` before the first.
    fn stand_in_vector(
        &self,
        guard: &ShardState,
        width: Option<usize>,
    ) -> Result<AddVectorsRequest, Status> {
        let stored = guard.index.as_ref().and_then(VectorIndex::dim_opt);
        let stored = stored.or(width);
        let stored =
            stored.ok_or_else(|| Status::internal("a shard that takes vectors has no width"))?;
        let tiers = self.config.matryoshka_prefix_dims.iter();
        let width = match self.config.matryoshka_active_dim {
            // Each tier is cut out of the vector as it comes.
            Some(_) => tiers.fold(stored, |width, tier| width.max(*tier as usize)),
            None => stored,
        };
        let mut vector = vec![0.0; width];
        vector[0] = 1.0;
        Ok(AddVectorsRequest::vectors_only(vector, width as u32, ""))
    }
}
