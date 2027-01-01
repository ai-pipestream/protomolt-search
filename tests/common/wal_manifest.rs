//! A full-history WAL manifest for tests that write a log by hand.

use pipestream_search::wal::{self, WalManifest};

/// A manifest at `dim` dimensions with `bucket_count` buckets: generation
/// 0, a fresh log id, no collection, no preexisting state and no backend
/// configuration.
pub fn wal_manifest(dim: u32, bucket_count: u32) -> WalManifest {
    WalManifest {
        collection: String::new(),
        dim,
        vector_backend: String::new(),
        vector_config_format: String::new(),
        vector_config_payload: Vec::new(),
        slot_offset: 0,
        generation: 0,
        bucket_bits: bucket_count.trailing_zeros(),
        bucket_count,
        preexisting_vectors: 0,
        preexisting_documents: 0,
        format_version: wal::FORMAT_VERSION,
        derived_fingerprint: String::new(),
        derived: Vec::new(),
        columns: None,
        vector_field: String::new(),
        log_id: wal::new_log_id().unwrap(),
        earlier: Vec::new(),
        made_from: None,
        after_loss: None,
        took_in: Vec::new(),
        first_log_id: String::new(),
        vector_embedding: Vec::new(),
    }
}
