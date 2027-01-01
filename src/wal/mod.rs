//! Per-shard write-ahead log (WAL): bucketed folder layout, writer, and
//! reader.
//!
//! One directory per shard generation at `<index path>.wal/gen-<NNNNNN>/`
//! holding:
//!
//! - `manifest.toml` — the shard shape (dimension, provider configuration,
//!   compatibility bit width, slot offset, generation) plus
//!   `bucket_bits`/`bucket_count` and a format version. Provider state starts
//!   incomplete on a from-scratch shard and the manifest is rewritten
//!   atomically when the shard gets one, whatever documents the log holds;
//!   the first logged vector locks it.
//! - `bucket-<NNN>.wal` — one append-only file per hash bucket. Every
//!   vector/document record routes to `bucket_of(id, bucket_count)` — the
//!   exact partition function the reshard tool splits by, so each bucket
//!   file is a pre-partitioned log slice a cheap split can consume
//!   without re-hashing a single record.
//! - `markers.wal` — FlushMarker / SnapshotMarker / LoggedBinding records (the first two carry no
//!   id, so they get their own small file instead of fanning out to every
//!   bucket).
//! - `kept-rows.toml` — only after an orderly stop that left rows unsealed;
//!   see `kept`.
//! - `sources.wal` — descriptor and original-source blobs shared
//!   by the generation's document records. Readers resolve their addresses
//!   before replay or replication; Flush syncs sources before row logs.
//!
//! Frames keep the `[u32 len LE][u32 crc32 IEEE of payload LE][prost
//! bytes]` format; `seq` is 1-based and gapless PER FILE. Durability:
//! a node's write reaches its files before it is applied (`WalWriter::stage`), without
//! an fsync (the WAL is on the add/flush/snapshot path, never the search path);
//! [`WalWriter::flush`] fsyncs every open file. A flush marker names the rows the catalog
//! seals at each durable point, and a reopening node cuts every file
//! back to the last one for its catalog, by the generation clock, except
//! for the rows an orderly stop kept. A
//! crash can also leave a TORN TAIL frame in any file; readers ignore it
//! with a warning, and [`scan_records`] reports the valid prefix so a
//! reopening node truncates the tail before appending again. Corruption
//! INSIDE a complete frame (CRC mismatch, seq gap) is a hard error with
//! the byte offset — and is scoped to the one bucket file it happened
//! in. A reopening node takes it for the end of the file if it is behind
//! the last durable point, where nothing says that a sync has succeeded,
//! and says what is gone.

mod after_loss;
mod anew;
mod append;
mod bucket;
mod calls;
mod crc;
#[cfg(test)]
pub(crate) mod faults;
mod fence;
mod frames;
mod hand_over;
mod hold;
mod kept;
mod layout;
mod manifest;
mod manifest_update;
mod merge;
mod newest;
mod origin;
mod recover;
mod sources;
mod stage;
mod tail;
mod trouble;
mod writer;

#[cfg(test)]
mod tests;

pub use after_loss::{AfterLoss, HeldRows};
pub(crate) use anew::Anew;
#[cfg(test)]
pub(crate) use append::{MarkerFault, FAIL_MARKER_SYNC};
pub(crate) use calls::{CallRows, Known, WriteCalls};
pub use crc::crc32;
pub(crate) use fence::{LogSync, Synced};
pub use frames::{scan_records, RecordReader, RecordScan};
pub(crate) use hand_over::NextLog;
pub(crate) use kept::{note_path, KeptRecords, KeptRows};
pub use layout::{
    bucket_path, gen_dir, is_lost_gen, is_no_log, latest_gen, manifest_path, markers_path,
    newest_gen, wal_dir, NewestGen, FORMAT_VERSION,
};
pub use manifest::{
    check_manifest_tables, describe_embedding, new_log_id, read_manifest, write_manifest,
    ColumnTable, EarlierLog, WalManifest, EARLIER_LOGS,
};
pub use newest::remember;
pub use origin::{MadeFrom, TakenIn, REMEMBERED};
pub use recover::durable_clock;
pub(crate) use stage::Staged;
#[cfg(test)]
pub(crate) use tail::LARGEST_READ;
pub use tail::{read_clocked_records, ClockedTail};
pub(crate) use trouble::try_disk;
pub use trouble::CannotLog;
pub use writer::{open_or_create, open_over, WalWriter};
