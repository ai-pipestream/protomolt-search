//! Documents of a catch-up of which it is not known yet whether a vector
//! follows.
//!
//! One segment takes rows with vectors, or documents alone, and a flush
//! refuses a tail that ends with documents alone behind rows with vectors.
//! A document behind unsealed vectors therefore waits here, with every record
//! that follows it. The next vector says that the rows are whole, and they go
//! on into the same segment. A flush marker says that the source sealed the
//! documents without a vector, and the replica seals the rows before them
//! first. The end of the log says neither: the vector may still come.

use prost::Message;

use crate::pb::wal::{wal_record, WalRecord};

use super::batch::Held;
use super::sync::ReplicaWriter;

/// The bytes of records that wait at most. For more, the replica seals the
/// rows before them without an answer, which costs it one segment if vectors
/// do follow.
pub(super) const MAX_BYTES: usize = 64 << 20;

/// The records that wait, in the order of the log. The first is a document.
pub(super) struct Undecided {
    records: Vec<WalRecord>,
    bytes: usize,
    max_bytes: usize,
    /// Whether documents went on to the replica past `max_bytes`, and the
    /// record that decides them has not come yet.
    passed_on: bool,
}

impl Undecided {
    pub(super) fn within(max_bytes: usize) -> Self {
        Self {
            records: Vec::new(),
            bytes: 0,
            max_bytes,
            passed_on: false,
        }
    }

    fn take(&mut self) -> Vec<WalRecord> {
        self.bytes = 0;
        std::mem::take(&mut self.records)
    }

    fn push(&mut self, record: WalRecord) {
        self.bytes = self.bytes.saturating_add(record.encoded_len());
        self.records.push(record);
    }
}

impl ReplicaWriter {
    /// Take the next record of the log.
    pub(super) async fn take(&mut self, record: WalRecord) -> Result<(), String> {
        match &record.op {
            Some(wal_record::Op::AddVectors(_)) => {
                self.apply_undecided().await?;
                self.undecided.passed_on = false;
            }
            Some(wal_record::Op::Flush(_)) => {
                self.seal_before_undecided().await?;
                self.undecided.passed_on = false;
            }
            _ if !self.undecided.records.is_empty() || self.may_be_alone(&record) => {
                self.undecided.push(record);
                if self.undecided.bytes > self.undecided.max_bytes {
                    self.seal_before_undecided().await?;
                    self.undecided.passed_on = true;
                }
                return Ok(());
            }
            _ => {}
        }
        self.apply(record).await
    }

    /// Whether `record` opens a row that the replica lacks, right behind
    /// rows with vectors that are not in a segment yet.
    fn may_be_alone(&self, record: &WalRecord) -> bool {
        let Some(wal_record::Op::AddDocuments(add)) = &record.op else {
            return false;
        };
        (self.unsealed_vectors || matches!(self.held, Held::Vectors(_)))
            && add.first_id == self.vector_tip()
            && add.first_id >= self.document_tip()
    }

    /// Seal the rows before the documents that wait, and apply those.
    async fn seal_before_undecided(&mut self) -> Result<(), String> {
        if self.undecided.records.is_empty() {
            return Ok(());
        }
        self.send_held().await?;
        self.flush().await?;
        self.apply_undecided().await
    }

    /// The log has no more records. A source of an older version ends it
    /// behind an open row, whose vector a seal here would lock out for good.
    pub(super) fn require_decided(&self) -> Result<(), String> {
        if self.undecided.records.is_empty() && !self.undecided.passed_on {
            return Ok(());
        }
        Err(
            "the primary's WAL ends with a document whose vector may still come; retry once it \
             has come, or after a Flush on the primary"
                .to_string(),
        )
    }

    async fn apply_undecided(&mut self) -> Result<(), String> {
        for record in self.undecided.take() {
            self.apply(record).await?;
        }
        Ok(())
    }
}
