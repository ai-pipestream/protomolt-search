//! On-disk shard paths, write-ahead log binding, and segment tail sealing.

mod cut_off_rows;
mod kept_rows;
mod last_flush;
mod open_rows;
mod paths;
mod row_names;
mod seal;
mod sealed_rows;
mod sealed_tip;
pub(in crate::node) mod vector_state;
mod waiting_rows;
mod wal;

pub use self::last_flush::LastFlush;
#[cfg(feature = "net")]
pub(crate) use self::open_rows::told as open_rows_told;
pub(crate) use self::paths::probe_path_exists;
pub use self::paths::{
    exact_vector_sidecar_path, live_docs_sidecar_path, recover_segments_swap, segments_root,
};
pub(in crate::node) use self::paths::{export_staging_dir, segments_old_dir};
pub(crate) use self::paths::{generation_tmp_dir, heap_store};
pub(crate) use self::row_names::Renumbered;
pub(in crate::node) use self::seal::{durable_live_docs, persist_live_docs, TailSeal};
pub(crate) use self::seal::{RowPart, TailSealer};
pub(in crate::node) use self::sealed_rows::{sealed_rows, unsealed_rows, SealedRows};
pub(in crate::node) use self::sealed_tip::refuse_rows_without_manifest;
pub(crate) use self::sealed_tip::sealed_row_tip;
pub(crate) use self::waiting_rows::WaitingRows;
pub(in crate::node) use self::wal::{
    check_wal_tables, internal_backend_config, open_wal, wire_backend_config,
    wire_backend_descriptor,
};
pub use self::wal::{refuse_unnamed_logs, unnamed_log};
pub(crate) use self::wal::{wal_append_or_degrade, wal_manifest};
