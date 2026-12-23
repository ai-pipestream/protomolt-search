//! A `.bm25` payload, doctored or not, inside a v8 envelope that agrees
//! with it. The stores save through a pass that validates the payload
//! first, so a test of the open-time validator needs an envelope built by
//! hand: one integrity entry spanning the payload, every checksum taken
//! from the bytes given. The reader then finds nothing wrong with the
//! envelope, and what it refuses is the payload.

use std::path::Path;

use pipestream_search::postings::{Bm25Reader, Bm25Store};
use pipestream_search::wal::crc32;

/// `payload` (the bytes of `Bm25Store::write_v6_to`, changed or cut as the
/// test needs) as a v8 file. The envelope itself refuses a payload under
/// 52 bytes, so cut no shorter than that to reach the validator.
pub fn sealed(payload: &[u8]) -> Vec<u8> {
    let base_version: u64 = match &payload[..8] {
        b"TVBM2506" => 6,
        b"TVBM2507" => 7,
        other => panic!("not a payload magic: {}", other.escape_ascii()),
    };
    let mut file = payload.to_vec();
    file[..8].copy_from_slice(b"TVBM2508");
    let payload_len = file.len() as u64;
    let name = b"payload";
    let mut table = 1u32.to_le_bytes().to_vec();
    table.extend((name.len() as u16).to_le_bytes());
    table.extend(name);
    table.extend(0u64.to_le_bytes());
    table.extend(payload_len.to_le_bytes());
    table.extend(crc32(&file).to_le_bytes());
    let table_crc = crc32(&table);
    file.extend(table);
    file.extend(table_crc.to_le_bytes());
    file.extend(payload_len.to_le_bytes());
    file.extend(base_version.to_le_bytes());
    file.extend(b"TVBMINTG");
    file
}

/// Seal `payload` at `path` and require both the loader and the reader to
/// refuse it.
pub fn assert_refused(path: &Path, payload: &[u8]) {
    std::fs::write(path, sealed(payload)).unwrap();
    assert!(Bm25Store::load(path).is_err(), "the loader accepted it");
    assert!(Bm25Reader::open(path).is_err(), "the reader accepted it");
}
