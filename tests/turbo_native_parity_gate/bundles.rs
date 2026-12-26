//! What the bundles that the tests write have in common.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::scratch::{scratch_path, ScratchPath};

static NEXT_FIXTURE_ID: AtomicUsize = AtomicUsize::new(1);

/// Directories of one test's bundle, gone with the test.
pub struct TempFixtureDir {
    pub bundle_dir: PathBuf,
    pub native_dir: PathBuf,
    _root: ScratchPath,
}

impl TempFixtureDir {
    pub fn new(tag: &str) -> Self {
        let id = NEXT_FIXTURE_ID.fetch_add(1, Ordering::Relaxed);
        let root = scratch_path(&format!("turbo-parity-{tag}-{}-{id}", std::process::id()));
        let bundle_dir = root.join("bundle");
        let native_dir = root.join("native");
        std::fs::create_dir_all(bundle_dir.join("weights")).unwrap();
        std::fs::create_dir_all(bundle_dir.join("reference")).unwrap();
        std::fs::create_dir_all(&native_dir).unwrap();
        Self {
            bundle_dir,
            native_dir,
            _root: root,
        }
    }
}

pub fn encode_safetensors(header_json: &str, payload: &[u8]) -> Vec<u8> {
    let mut header = header_json.as_bytes().to_vec();
    while !(8 + header.len()).is_multiple_of(8) {
        header.push(b' ');
    }
    let mut out = Vec::with_capacity(8 + header.len() + payload.len());
    out.extend_from_slice(&(header.len() as u64).to_le_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(payload);
    out
}

pub fn manifest_produced_by() -> serde_json::Value {
    serde_json::json!({
        "tool": "parity-fixture",
        "tool_version": "0.1.0",
        "container": "host",
        "reproducible": true
    })
}

/// The manifest's list of `files` with their digests.
pub fn file_entries(files: &[(&str, &[u8])]) -> Vec<serde_json::Value> {
    let entry = |(path, bytes): &(&str, &[u8])| {
        serde_json::json!({
            "path": path,
            "size": bytes.len(),
            "sha256": turbo_sha256::sha256(bytes).to_hex(),
        })
    };
    files.iter().map(entry).collect()
}
