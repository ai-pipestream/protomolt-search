//! How far a round of a catch-up has got in the log of the primary, as the counts of the
//! copy show.
//!
//! Within one log every record with data adds a vector slot, adds a document slot or
//! deletes a live row, and a copy applies each of the three in the order of the log. So a
//! copy whose three counts are at least those after a record has every record up to
//! there, also when its documents arrive before their vectors.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};

use serde::{Deserialize, Serialize};

use super::ReplicaCursor;
use crate::pb::wal::{wal_record::Op, WalRecord};
use crate::pb::HealthResponse;
use crate::wal::EarlierLog;

/// How far the slots of a copy are filled, and how many deletes it has. Within one log
/// each record with data makes one of the three greater.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Filled {
    pub documents: u64,
    /// 0 in a shard without vectors, whose sealed rows count as vectors otherwise.
    pub vectors: u64,
    pub deletes: u64,
}

impl Filled {
    pub(crate) fn of(health: &HealthResponse) -> Self {
        Self {
            documents: health.document_slots,
            vectors: match health.holds_vectors {
                true => health.num_vectors,
                false => 0,
            },
            deletes: health.deleted_docs,
        }
    }

    /// The parts that records brought: each document, each vector and each delete is one.
    pub(crate) fn parts(&self) -> u64 {
        self.documents + self.vectors + self.deletes
    }

    pub(crate) fn has_all_of(&self, other: &Self) -> bool {
        self.documents >= other.documents
            && self.vectors >= other.vectors
            && self.deletes >= other.deletes
    }

    /// What a shard with this holds after `record`, when its rows begin at `slot_offset`.
    /// Its documents end with the last one: rows before it can have a vector alone.
    fn after(mut self, record: &WalRecord, slot_offset: u64) -> Self {
        match &record.op {
            Some(Op::AddVectors(add)) => {
                let batch = add.batch.as_ref();
                let rows = batch.map(|it| (it.vectors.len() as u64).checked_div(it.dim.into()));
                self.vectors += rows.flatten().unwrap_or(0);
            }
            Some(Op::AddDocuments(add)) => {
                let end = add.first_id + add.documents.len() as u64;
                self.documents = end.saturating_sub(slot_offset).max(self.documents);
            }
            Some(Op::DeleteDocument(_) | Op::Replacement(_)) => self.deletes += 1,
            _ => {}
        }
        self
    }
}

/// The place of a record in a log, and what a shard holds that has every record up to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CountedPlace {
    pub(crate) clock: u64,
    pub(crate) filled: Filled,
}

/// A record that the round has read and does not know to be in the copy.
#[derive(Debug)]
struct Read {
    place: CountedPlace,
    /// The counts don't show whether the copy has it.
    is_uncounted: bool,
}

/// The records of one round, from the place of the copy on.
#[derive(Debug)]
pub(crate) struct RoundProgress {
    /// Where the round started.
    from: ReplicaCursor,
    /// What the copy held there.
    held: Filled,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    /// The copy has every record up to here.
    through: CountedPlace,
    read: VecDeque<Read>,
    /// The log that the round reads.
    log: ReadLog,
    /// The id of the first row of the shard.
    slot_offset: u64,
    /// What the copy held when the round began, which an earlier one may have brought.
    held_before: Filled,
    /// The round has read a record of which nobody can say where it is.
    is_lost: bool,
}

/// A log, and the names it had before its restarts.
#[derive(Clone, Debug)]
pub(crate) struct ReadLog {
    pub(crate) log_id: String,
    pub(crate) earlier: Vec<EarlierLog>,
}

impl ReadLog {
    /// The last clock that it had under the earlier name `log_id`.
    fn end_of(&self, log_id: &str) -> Option<u64> {
        let mut earlier = self.earlier.iter();
        earlier
            .find(|it| it.log_id == log_id)
            .map(|it| it.end_clock)
    }
}

impl State {
    /// The copy has the first `count` of the records that were read.
    fn has_the_first(&mut self, count: usize) {
        let confirmed = self.read.drain(..count);
        if let Some(through) = confirmed.map(|it| it.place).next_back() {
            self.through = through;
        }
    }

    /// Whether a record at `clock`, after the one at `last`, is at a place that the copy can
    /// name, when it stood in the log `log_id` before.
    ///
    /// A restart of the primary can cut records off, and its log goes on with others under
    /// another name. A copy that held more than the log had at that end can have those, and
    /// its counts do not tell them from the new ones.
    fn goes_past(&mut self, log_id: &str, last: CountedPlace, clock: u64) -> bool {
        if self.log.log_id != log_id {
            match self.log.end_of(log_id) {
                Some(end) if clock <= end => {}
                Some(end) if last.clock > end || last.filled.has_all_of(&self.held_before) => {}
                _ => self.is_lost = true,
            }
        }
        !self.is_lost
    }
}

impl RoundProgress {
    /// For a round of a copy that held `held` at `from`.
    pub(crate) fn new(from: ReplicaCursor, held: Filled) -> Self {
        let clock = from.clock;
        let state = State {
            through: CountedPlace {
                clock,
                filled: held,
            },
            read: VecDeque::new(),
            log: ReadLog {
                log_id: from.log_id.clone(),
                earlier: from.log_earlier.clone(),
            },
            slot_offset: 0,
            held_before: held,
            is_lost: false,
        };
        Self {
            from,
            held,
            state: Mutex::new(state),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("progress lock poisoned")
    }

    /// The round reads the live log of the primary, which is as `source` says, and the copy
    /// holds `held` before it.
    pub(super) fn follows(&self, source: &HealthResponse, held: Filled) {
        let mut state = self.state();
        state.held_before = held;
        state.slot_offset = source.slot_offset;
        state.log = ReadLog {
            log_id: source.wal_log_id.clone(),
            earlier: (source.wal_earlier_logs.iter().cloned())
                .map(Into::into)
                .collect(),
        };
    }

    /// The round goes on to apply `record`.
    pub(super) fn reads(&self, record: &WalRecord) {
        let mut state = self.state();
        let last = state.read.back().map_or(state.through, |it| it.place);
        if !state.goes_past(&self.from.log_id, last, record.clock) {
            return;
        }
        let filled = last.filled.after(record, state.slot_offset);
        state.read.push_back(Read {
            place: CountedPlace {
                clock: record.clock,
                filled,
            },
            is_uncounted: matches!(record.op, Some(Op::Bind(_))),
        });
    }

    /// The log to name with a place at `clock`: the one that the copy names, and past the end
    /// of that one the log which its primary went on in after a restart.
    pub(crate) fn log_at(&self, clock: u64) -> ReadLog {
        let state = self.state();
        match state.log.end_of(&self.from.log_id) {
            Some(end) if clock > end => state.log.clone(),
            _ => ReadLog {
                log_id: self.from.log_id.clone(),
                earlier: self.from.log_earlier.clone(),
            },
        }
    }

    /// The copy has confirmed every record before the one that was read last.
    pub(super) fn has_the_earlier(&self) {
        let mut state = self.state();
        let earlier = state.read.len().saturating_sub(1);
        state.has_the_first(earlier);
    }

    /// The copy has confirmed every record that was read.
    pub(super) fn has_all(&self) {
        let mut state = self.state();
        let all = state.read.len();
        state.has_the_first(all);
    }

    /// The last place up to which a copy that holds `held` has every record, when the round
    /// has brought data up to there. A binding alone is none: a restart can take it away,
    /// and the counts would not show it.
    pub(crate) fn reached(&self, held: Filled) -> Option<CountedPlace> {
        let state = self.state();
        let in_the_copy = state
            .read
            .iter()
            .take_while(|it| !it.is_uncounted && held.has_all_of(&it.place.filled));
        let reached = in_the_copy.last().map_or(state.through, |it| it.place);
        let has_it = held.has_all_of(&reached.filled);
        (reached.filled != self.held && has_it).then_some(reached)
    }

    /// Whether the round started at `clock` of the log `log_id`.
    pub(crate) fn is_from(&self, log_id: &str, generation: u64, clock: u64) -> bool {
        let from = &self.from;
        (from.log_id.as_str(), from.wal_generation, from.clock) == (log_id, generation, clock)
    }
}
