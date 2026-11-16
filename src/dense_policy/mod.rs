//! The dense execution policy behind `DENSE_EXECUTION_MODE_AUTO`: measured
//! evidence, bound to one generation of one corpus on one provider and score
//! space, that says at which request keys an approximate technique met the
//! policy's recall target against the exhaustive selection.
//!
//! The document is the version-2 `DenseExecutionPolicyDocument` protobuf,
//! persisted as its binary encoding and fingerprinted by SHA-256 of those
//! bytes. [`DenseExecutionPolicy::decode`] validates it strictly: any other
//! format version (including the version-1 TOML schema), an unknown enum,
//! an inverted band, a half-set control pair or a duplicate key refuses.
//! Its identity is checked against the live cluster before any point is
//! consulted, and a mismatch names the field. A request qualifies only at a
//! point whose key it matches exactly (`k`, selectivity band, output
//! precision, execution shape, and a named candidate depth): no
//! interpolation between points and no evidence carried across a changed
//! precision, routing or shape. Each point also carries the latency of its
//! approximate technique and of the exhaustive one on the measured fleet's
//! hardware ([`host_fingerprint`]); AUTO selects a point only where it was
//! measured faster, and only on that hardware.

use std::path::Path;

use prost::Message;

use crate::pb::{DenseExecutionPolicyDocument, DensePolicyPoint};

mod hardware;
mod qualify;
mod slot;
#[cfg(test)]
mod tests;
mod validate;

pub use hardware::{cpu_identity, host_fingerprint, local_host_profile, shared_host};
pub use slot::{PolicySlot, SweepGuard};

pub use qualify::{Qualification, Qualified, RequestKey};

pub const FORMAT_VERSION: u32 = 2;

/// Selectivity of a request without a filter: the whole corpus.
pub const UNFILTERED_PPM: u32 = 1_000_000;

/// Upper bound on `finish_settle_us` in a policy point (60 seconds).
pub const MAX_FINISH_SETTLE_US: u32 = 60_000_000;

/// What the live cluster reports; the policy must match it field by field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveIdentity {
    pub provider_backend: String,
    pub scoring_fingerprint: String,
    /// Every shard's mutation state ([`corpus_version`]): a write, a
    /// tombstone, a replacement or a rebuild moves it even at the same
    /// row count.
    pub corpus_version: String,
    pub corpus_generation: u64,
    pub corpus_rows: u64,
    pub dimensions: u32,
}

/// A validated, immutable policy.
#[derive(Clone, Debug)]
pub struct DenseExecutionPolicy {
    document: DenseExecutionPolicyDocument,
    fingerprint: String,
}

impl DenseExecutionPolicy {
    pub fn load(path: &Path) -> Result<Self, String> {
        let bytes = std::fs::read(path)
            .map_err(|error| format!("read dense execution policy {}: {error}", path.display()))?;
        Self::decode(&bytes)
            .map_err(|error| format!("dense execution policy {}: {error}", path.display()))
    }

    /// Decode and validate the binary document; the fingerprint is that of
    /// these exact bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let document = DenseExecutionPolicyDocument::decode(bytes).map_err(|error| {
            format!("not a version-{FORMAT_VERSION} binary protobuf policy document: {error}")
        })?;
        validate::document(&document)?;
        Ok(Self {
            document,
            fingerprint: crate::sha256::hex_digest(bytes),
        })
    }

    /// Validate a document built in memory, fingerprinting its encoding.
    pub fn from_document(document: DenseExecutionPolicyDocument) -> Result<Self, String> {
        Self::decode(&document.encode_to_vec())
    }

    /// Write the binary document `load` reads, fsynced, through a temporary
    /// file renamed into place so a reader never sees a partial policy. The
    /// temporary name is unique to this write, so concurrent or retried
    /// saves never share one.
    pub fn save(&self, path: &Path) -> Result<(), String> {
        static WRITES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let bytes = self.document.encode_to_vec();
        let write_id = WRITES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut name = path.file_name().unwrap_or_default().to_os_string();
        name.push(format!(".tmp-{}-{write_id}", std::process::id()));
        let temporary = path.with_file_name(name);
        let write = || -> std::io::Result<()> {
            use std::io::Write;
            let mut file = std::fs::File::create(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(&temporary, path)?;
            // The rename is durable only once the directory entry is.
            match path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
                Some(dir) => std::fs::File::open(dir)?.sync_all(),
                None => Ok(()),
            }
        };
        write().map_err(|error| {
            let _ = std::fs::remove_file(&temporary);
            format!("write dense execution policy {}: {error}", path.display())
        })
    }

    /// The policy binds to one live identity; the first field that
    /// differs is named.
    pub fn verify_identity(&self, live: &LiveIdentity) -> Result<(), String> {
        let doc = &self.document;
        let strings = [
            (
                "provider_backend",
                &doc.provider_backend,
                &live.provider_backend,
            ),
            (
                "scoring_fingerprint",
                &doc.scoring_fingerprint,
                &live.scoring_fingerprint,
            ),
            ("corpus_version", &doc.corpus_version, &live.corpus_version),
        ];
        for (name, expected, actual) in strings {
            if expected != actual {
                return Err(format!(
                    "dense execution policy {:?} {name} {expected:?} does not match live {actual:?}",
                    doc.policy_id
                ));
            }
        }
        let numbers = [
            (
                "corpus_generation",
                doc.corpus_generation,
                live.corpus_generation,
            ),
            ("corpus_rows", doc.corpus_rows, live.corpus_rows),
            (
                "dimensions",
                u64::from(doc.dimensions),
                u64::from(live.dimensions),
            ),
        ];
        for (name, expected, actual) in numbers {
            if expected != actual {
                return Err(format!(
                    "dense execution policy {:?} {name} {expected} does not match live {actual}",
                    doc.policy_id
                ));
            }
        }
        Ok(())
    }

    pub fn policy_id(&self) -> &str {
        &self.document.policy_id
    }

    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    pub fn measured_queries(&self) -> u32 {
        self.document.measured_queries
    }

    pub fn target_recall_ppm(&self) -> u32 {
        self.document.target_recall_ppm
    }

    pub fn points(&self) -> &[DensePolicyPoint] {
        &self.document.points
    }

    pub fn hardware_fingerprint(&self) -> &str {
        &self.document.hardware_fingerprint
    }

    pub fn document(&self) -> &DenseExecutionPolicyDocument {
        &self.document
    }
}

/// The corpus version of a fleet: SHA-256 over every shard's statistics
/// epoch and incarnation, in shard order. A shard advances its epoch on
/// every write, delete, replacement and published rebuild, and draws a new
/// incarnation when it reopens, so evidence measured on one state never
/// certifies another.
pub fn corpus_version<'a>(shards: impl IntoIterator<Item = (u64, &'a [u8])>) -> String {
    let mut bytes = b"protomolt-dense-corpus-version-v1\0".to_vec();
    for (epoch, incarnation) in shards {
        bytes.extend_from_slice(&epoch.to_le_bytes());
        bytes.extend_from_slice(&(incarnation.len() as u64).to_le_bytes());
        bytes.extend_from_slice(incarnation);
    }
    crate::sha256::hex_digest(&bytes)
}

fn is_corpus_version(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Filter selectivity in parts per million: `admitted` rows of `rows`,
/// floored, never below 1 when anything is admitted, and the whole corpus
/// (1,000,000) when nothing filters.
pub fn selectivity_ppm(admitted: u64, rows: u64) -> u32 {
    if rows == 0 || admitted >= rows {
        return UNFILTERED_PPM;
    }
    if admitted == 0 {
        return 0;
    }
    let ppm = admitted.saturating_mul(u64::from(UNFILTERED_PPM)) / rows;
    u32::try_from(ppm.max(1)).unwrap_or(UNFILTERED_PPM)
}
