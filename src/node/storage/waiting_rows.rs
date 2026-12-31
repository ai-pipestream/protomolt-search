//! Documents that wait for their vectors: since when, and how a shard goes on once
//! they are deleted.
//!
//! A segment's documents and vectors cover the same rows. So a deleted document that
//! never got its vector gets a stand-in, which no search sees, and the log has it for
//! the copies, splits and compactions that read it.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::time::SystemTime;

use crate::node::vectors::check_sealed_rows_have_vectors;
use crate::node::*;

#[derive(Default)]
pub(crate) struct WaitingRows {
    /// The routing keys of those that have one, by slot. The records of a row's two
    /// parts carry the same.
    keys: BTreeMap<u64, Vec<u8>>,
    /// Where the documents of a call begin, as far as this process has seen it.
    calls: BTreeSet<u64>,
    /// The first of them, and since when it is that.
    since: Option<(u64, SystemTime)>,
}

impl WaitingRows {
    pub(in crate::node) fn add_key(&mut self, slot: u64, key: &[u8]) {
        self.keys.insert(slot, key.to_vec());
    }

    /// The next document, at `slot`, is the first one of a call.
    pub(in crate::node) fn begin_call(&mut self, slot: u64) {
        self.calls.insert(slot);
    }

    /// The same rows in the shard that a compaction made of this one, where the first
    /// of them is `slot`.
    pub(crate) fn go_on_at(&mut self, before: &Self, slot: u64) {
        let Some((first, since)) = before.since else {
            return;
        };
        self.since = Some((slot, since));
        let calls = before.calls.range(first..);
        self.calls = calls.map(|call| slot + (call - first)).collect();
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
        let since = self.waiting.since.filter(|(slot, _)| Some(*slot) == first);
        self.waiting.since = first.map(|slot| since.unwrap_or((slot, SystemTime::now())));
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
        let keys = &mut self.waiting.keys;
        if keys
            .first_key_value()
            .is_some_and(|(slot, _)| *slot < first)
        {
            *keys = keys.split_off(&first);
        }
    }

    /// Since when the first waiting document waits, in milliseconds of Unix time.
    pub(crate) fn waits_since(&self) -> Option<u64> {
        let (_, since) = self.waiting.since?;
        let since = since.duration_since(SystemTime::UNIX_EPOCH).ok()?;
        u64::try_from(since.as_millis()).ok()
    }

    /// The slots of the first waiting documents, up to `end`, whose calls have nothing
    /// left: every document of theirs is deleted. While one of a call is live, its
    /// client can still bring all the vectors.
    fn deleted_calls_that_wait(&self, end: u64) -> Range<u64> {
        let Some(first) = self.waits_from() else {
            return 0..0;
        };
        let documents = self.bm25.as_ref().map_or(0, Bm25Shard::next_doc_id);
        let ends = self.waiting.calls.range(first + 1..).copied();
        let mut deleted = first..first;
        for call_end in ends.chain([u64::from(documents)]) {
            let mut call = deleted.end..call_end;
            if call_end > end || !call.all(|slot| self.live_docs.is_deleted(slot as usize)) {
                break;
            }
            deleted.end = call_end;
        }
        deleted
    }
}

impl NodeServiceImpl {
    /// End the wait of the documents before the slot `end` whose clients are gone and
    /// that somebody deleted. The caller holds the shard's one place for streams: a
    /// stream of vectors that is under way would lose its place.
    pub(in crate::node) fn close_deleted_rows(
        &self,
        guard: &mut ShardState,
        end: u64,
    ) -> Result<(), Status> {
        let slots = guard.deleted_calls_that_wait(end);
        if slots.is_empty() || check_sealed_rows_have_vectors(guard).is_err() {
            return Ok(());
        }
        let stand_in = self.stand_in_vector(guard)?;
        for slot in slots {
            let key = guard.waiting.keys.get(&slot).cloned();
            self.apply_batch_locked(guard, stand_in.clone(), key)?;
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
        self.close_deleted_rows(&mut guard, u64::MAX)
    }

    /// A vector of the width that the shard's own come in.
    fn stand_in_vector(&self, guard: &ShardState) -> Result<AddVectorsRequest, Status> {
        let stored = guard.index.as_ref().and_then(VectorIndex::dim_opt);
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
