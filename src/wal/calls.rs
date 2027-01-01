//! How many rows of each write call the log holds, for a writer that lost the answer.
//!
//! A write stream stores its rows as they come. If its connection dies, the writer does not
//! know how many arrived. It sends the stream again, says which call it repeats, and the shard
//! goes on behind the rows that it has.
//!
//! The first row record of a stream follows a [`LoggedWriteCall`], and the rows up to the next
//! one are of that call. So the log answers for itself: a reopening that cuts rows cuts them
//! here too, and a call whose note is gone has no row in it.

use std::collections::HashMap;

use super::kept::rows_of;
use super::writer::WalWriter;
use crate::pb::wal::{wal_record, LoggedWriteCall, WalRecord};
use crate::pb::WriteCall;

/// So many writers are remembered. Each process is one for every address it writes to, and the
/// one that has not written for longest is forgotten first.
const MOST_WRITERS: usize = 1_024;

/// Rows of one write call.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CallRows {
    pub(crate) documents: u64,
    pub(crate) vectors: u64,
    /// Documents of others are between these or behind them.
    pub(crate) are_apart: bool,
}

/// What a log knows of a call that comes to be written.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Known {
    /// The rows that its earlier tries have stored.
    Stored(CallRows),
    /// A later try has come before it, so nobody waits for this one.
    Over,
    /// An earlier try can have stored rows that this log cannot tell from others.
    Unknown,
}

/// A call, all its tries together.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Call {
    /// The number of its first try.
    first_try: u64,
    /// The number of its last try that stored a row.
    number: u64,
    rows: CallRows,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Writer {
    /// The first call of it in this log.
    since: u64,
    calls: Vec<Call>,
    /// The turn of its last call.
    last: u64,
}

/// The write calls of one log that their writers can still repeat.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct WriteCalls {
    writers: HashMap<Vec<u8>, Writer>,
    /// Counts the calls.
    turn: u64,
    /// The writer and the first try of the call that the next rows are of.
    current: Option<(Vec<u8>, u64)>,
    /// The one that the last document is of.
    last_document: Option<(Vec<u8>, u64)>,
}

/// What a record of the log changes about the calls.
pub(super) enum Change {
    Note(LoggedWriteCall),
    Rows { documents: u64, vectors: u64 },
}

impl Change {
    pub(super) fn by(op: &wal_record::Op) -> Option<Self> {
        let (documents, vectors) = match op {
            wal_record::Op::WriteCall(note) => return Some(Self::Note(note.clone())),
            wal_record::Op::AddDocuments(add) => (add.documents.len() as u64, 0),
            wal_record::Op::AddVectors(add) => (0, rows_of(add)),
            _ => return None,
        };
        Some(Self::Rows { documents, vectors })
    }
}

impl WriteCall {
    fn first(&self) -> u64 {
        match self.first_try {
            0 => self.number,
            first => first,
        }
    }
}

impl WriteCalls {
    /// What the log knows of the earlier tries of `name`.
    pub(crate) fn known(&self, name: &WriteCall) -> Known {
        let writer = self.writers.get(&name.writer);
        let call = writer.and_then(|it| it.calls.iter().find(|it| it.first_try == name.first()));
        match (writer, call) {
            (_, Some(call)) if call.number >= name.number => Known::Over,
            (_, Some(call)) => Known::Stored(self.rows_of(&name.writer, call)),
            (_, None) if name.first_try == 0 => Known::Stored(CallRows::default()),
            // The writer knew the end of a call that is in this log before it made the first
            // try, so the log would have that one if it had stored a row.
            (Some(writer), None)
                if writer.since < name.first_try
                    && !name.open_at_first_try.contains(&writer.since) =>
            {
                Known::Stored(CallRows::default())
            }
            _ => Known::Unknown,
        }
    }

    fn rows_of(&self, writer: &[u8], call: &Call) -> CallRows {
        let last = self.last_document.as_ref();
        let is_last = last.is_some_and(|(id, first)| id == writer && *first == call.first_try);
        CallRows {
            are_apart: call.rows.documents > 0 && (call.rows.are_apart || !is_last),
            ..call.rows
        }
    }

    fn note(&mut self, note: &LoggedWriteCall) {
        if note.starts_over {
            *self = Self::default();
        }
        self.current = None;
        let Some(name) = &note.call else { return };
        self.turn += 1;
        let since = match note.since {
            0 => name.number,
            since => since,
        };
        let writer = self.writers.entry(name.writer.clone());
        let writer = writer.or_insert_with(|| Writer {
            since,
            calls: Vec::new(),
            last: 0,
        });
        writer.last = self.turn;
        // Its writer has given up a call that it says is over, and does not repeat it.
        writer
            .calls
            .retain(|call| call.first_try != name.first() && !name.says_is_over(call.number));
        writer.calls.push(Call {
            first_try: name.first(),
            number: name.number,
            rows: CallRows {
                documents: note.documents,
                vectors: note.vectors,
                are_apart: note.documents_are_apart,
            },
        });
        self.current = Some((name.writer.clone(), name.first()));
        if note.documents > 0 && !note.documents_are_apart {
            self.last_document.clone_from(&self.current);
        }
        if self.writers.len() > MOST_WRITERS {
            let oldest = self.writers.iter().min_by_key(|(_, writer)| writer.last);
            let oldest = oldest.map(|(id, _)| id.clone());
            self.writers.remove(&oldest.expect("there are some"));
        }
    }

    /// Follow a record of the log.
    pub(super) fn follow(&mut self, op: &wal_record::Op) {
        if let Some(change) = Change::by(op) {
            self.change(&change);
        }
    }

    pub(super) fn change(&mut self, change: &Change) {
        let (documents, vectors) = match change {
            Change::Note(note) => return self.note(note),
            Change::Rows { documents, vectors } => (*documents, *vectors),
        };
        if documents > 0 {
            self.last_document.clone_from(&self.current);
        }
        let Some((writer, first_try)) = &self.current else {
            return;
        };
        let calls = self.writers.get_mut(writer).map(|writer| &mut writer.calls);
        let call = calls.and_then(|calls| calls.iter_mut().find(|it| it.first_try == *first_try));
        if let Some(call) = call {
            call.rows.documents += documents;
            call.rows.vectors += vectors;
        }
    }

    pub(super) fn follow_record(&mut self, record: &WalRecord) {
        if let Some(op) = &record.op {
            self.follow(op);
        }
    }

    /// The notes that make a new log know what this one does, but for the call that the next
    /// rows are of: a log is rewritten up to a point where one can be under way.
    pub(super) fn notes(&self) -> Vec<LoggedWriteCall> {
        let mut writers: Vec<_> = self.writers.iter().collect();
        writers.sort_by_key(|(_, writer)| writer.last);
        let note = |id: &Vec<u8>, writer: &Writer, call: &Call, still_open| LoggedWriteCall {
            call: Some(WriteCall {
                writer: id.clone(),
                number: call.number,
                still_open,
                first_try: if call.first_try == call.number {
                    0
                } else {
                    call.first_try
                },
                open_at_first_try: Vec::new(),
            }),
            starts_over: false,
            documents: call.rows.documents,
            vectors: call.rows.vectors,
            since: writer.since,
            documents_are_apart: self.rows_of(id, call).are_apart,
        };
        let mut notes = Vec::new();
        for (id, writer) in writers {
            for (at, call) in writer.calls.iter().enumerate() {
                let before = writer.calls[..at].iter().map(|call| call.number).collect();
                notes.push(note(id, writer, call, before));
            }
        }
        // The rows that follow in the new log are of the last note's call. That is the current
        // one, as the last of the writer that wrote last.
        if self.current.is_none() && !notes.is_empty() {
            notes.push(LoggedWriteCall::default());
        }
        notes
    }
}

impl WalWriter {
    pub(crate) fn write_calls(&self) -> &WriteCalls {
        &self.calls
    }

    /// The next rows are of the call `name`, whose earlier tries have stored `rows`. Without a
    /// name they are of a call that nobody can repeat.
    pub(crate) fn next_rows_are_of(&mut self, name: Option<&WriteCall>, rows: CallRows) {
        self.next_call = match name {
            Some(name) => Some(LoggedWriteCall {
                call: Some(WriteCall {
                    open_at_first_try: Vec::new(),
                    ..name.clone()
                }),
                documents: rows.documents,
                vectors: rows.vectors,
                documents_are_apart: rows.are_apart,
                ..LoggedWriteCall::default()
            }),
            None => self.calls.current.is_some().then(LoggedWriteCall::default),
        };
    }

    /// The next rows are of a call that nobody can repeat. Returns the one that they were to be
    /// of, for [`Self::next_rows_are_of_the_call`].
    pub(crate) fn next_rows_are_of_nobody(&mut self) -> Option<LoggedWriteCall> {
        let nobody = self.calls.current.is_some().then(LoggedWriteCall::default);
        std::mem::replace(&mut self.next_call, nobody)
    }

    pub(crate) fn next_rows_are_of_the_call(&mut self, call: Option<LoggedWriteCall>) {
        self.next_call = call;
    }

    /// The next rows come from the log of another copy, which knows whose they are. From then
    /// on this log cannot say that it lacks a call.
    pub(crate) fn next_rows_are_replayed(&mut self) {
        let knows_any = !self.calls.writers.is_empty();
        self.next_call = knows_any.then(|| LoggedWriteCall {
            starts_over: true,
            ..LoggedWriteCall::default()
        });
    }

    /// Know what the log that this one replaces did after the rows that are in here.
    pub(crate) fn go_on_with(&mut self, calls: &WriteCalls) -> std::io::Result<()> {
        for note in calls.notes() {
            self.append(wal_record::Op::WriteCall(note))?;
        }
        Ok(())
    }

    /// Take over the call that the next rows of `replaced` would have been of.
    pub(crate) fn take_next_call(&mut self, replaced: &Self) {
        self.next_call.clone_from(&replaced.next_call);
    }
}
