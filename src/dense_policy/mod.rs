//! The dense execution policy behind `DENSE_EXECUTION_MODE_AUTO`: measured
//! evidence, bound to one generation of one corpus on one provider and score
//! space, that says at which request keys an approximate technique met the
//! policy's recall target against the exhaustive selection.
//!
//! The document is the `DenseExecutionPolicyDocument` protobuf at
//! [`FORMAT_VERSION`], persisted as its binary encoding and fingerprinted by
//! SHA-256 of those bytes. [`DenseExecutionPolicy::decode`] validates it
//! strictly: any other format version (the version-1 TOML schema, version 2,
//! which predates the speed rule, and version 3, whose graph walks kept no
//! spare candidates), an unknown enum,
//! an inverted band, a half-set control pair or a duplicate key refuses.
//! Its identity is checked against the live cluster before any point is
//! consulted, and a mismatch names the field. A request qualifies only at a
//! point whose key it matches exactly (`k`, selectivity band, output
//! precision, execution shape, and a named candidate depth): no
//! interpolation between points and no evidence carried across a changed
//! precision, routing or shape. Each point also carries the latency of its
//! approximate technique and of the exhaustive one on the measured fleet's
//! hardware ([`fleet_fingerprint`]); AUTO selects a point only where it was
//! measured faster by the margin [`MAX_SPEED_RATIO_PPM`] sets, and only on
//! that hardware.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use prost::Message;

use crate::pb::{DenseExecutionPolicyDocument, DensePolicyPoint};

mod hardware;
mod qualify;
#[cfg(test)]
mod save_tests;
mod slot;
#[cfg(test)]
mod tests;
mod validate;

pub use hardware::{fleet_fingerprint, is_profiled_host, local_host_profile, normalize_host};
pub use slot::PolicySlot;

pub use qualify::{Measured, Qualification, Qualified, RequestKey};

pub const FORMAT_VERSION: u32 = 4;

/// The share of the exhaustive technique's p50, in parts per million, that a
/// point's approximate p50 may reach and still serve: a point must win by a
/// margin, because one sweep's timings of two techniques differ by noise.
pub const MAX_SPEED_RATIO_PPM: u32 = 900_000;

/// The fewest sample queries a sweep measures.
pub const MIN_MEASURED_QUERIES: u32 = 64;

/// Selectivity of a request without a filter: the whole corpus.
pub const UNFILTERED_PPM: u32 = 1_000_000;

/// What the live cluster reports; the policy must match it field by field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveIdentity {
    pub provider_backend: String,
    pub scoring_fingerprint: String,
    pub corpus_generation: u64,
    pub corpus_rows: u64,
    pub deleted_docs: u64,
    pub dimensions: u32,
    pub corpus_fingerprint: String,
    /// The embedding the vector field holds; the policy's model must be it.
    pub embedding: Option<crate::pb::VectorEmbedding>,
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
    /// these exact bytes. The bytes must be exactly what this version writes
    /// for the document: a field it does not define (one a removed control
    /// used, say) would otherwise be dropped and the rest served without it.
    /// A document another encoder wrote differently (explicit defaults,
    /// fields out of tag order) is refused too; `save` writes the form read.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let document = DenseExecutionPolicyDocument::decode(bytes).map_err(|error| {
            format!("not a version-{FORMAT_VERSION} binary protobuf policy document: {error}")
        })?;
        validate::document(&document)?;
        if document.encode_to_vec() != bytes {
            return Err(format!(
                "the document carries a field or an encoding version {FORMAT_VERSION} does not \
                 write; a policy is read only as this version saved it"
            ));
        }
        Ok(Self {
            document,
            fingerprint: turbo_sha256::sha256(bytes).to_hex(),
        })
    }

    /// Validate a document built in memory, fingerprinting its encoding.
    pub fn from_document(document: DenseExecutionPolicyDocument) -> Result<Self, String> {
        Self::decode(&document.encode_to_vec())
    }

    /// Write the binary document `load` reads, fsynced, through a unique
    /// temporary file renamed into place with parent-directory fsync so
    /// concurrent saves never race and readers never see a partial policy.
    pub fn save(&self, path: &Path) -> Result<(), String> {
        self.save_through(path, &unique_sibling(path)?)
    }

    /// `save` through the temporary file named. A name already taken
    /// refuses, and both that file and `path` stay as they were.
    fn save_through(&self, path: &Path, temporary: &Path) -> Result<(), String> {
        let bytes = self.document.encode_to_vec();
        let write = || -> std::io::Result<()> {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(temporary)?;
            if let Err(err) = file.write_all(&bytes).and_then(|()| file.sync_all()) {
                let _ = std::fs::remove_file(temporary);
                return Err(err);
            }
            drop(file);
            if let Err(err) = std::fs::rename(temporary, path) {
                let _ = std::fs::remove_file(temporary);
                return Err(err);
            }
            let parent = match path.parent() {
                Some(p) if !p.as_os_str().is_empty() => p,
                _ => Path::new("."),
            };
            std::fs::File::open(parent)?.sync_all()?;
            Ok(())
        };
        write().map_err(|error| format!("write dense execution policy {}: {error}", path.display()))
    }

    /// The policy binds to one live identity; the first field that
    /// differs is named.
    pub fn verify_identity(&self, live: &LiveIdentity) -> Result<(), String> {
        let doc = &self.document;
        crate::mapped_vector::require_model(
            &format!("dense execution policy {:?}", doc.policy_id),
            &doc.embedding_model,
            live.embedding.as_ref(),
        )?;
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
            (
                "corpus_fingerprint",
                &doc.corpus_fingerprint,
                &live.corpus_fingerprint,
            ),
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
            ("deleted_docs", doc.deleted_docs, live.deleted_docs),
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

/// A hidden sibling of `path` that no other call in this process is given:
/// the temporary file of one save. A path that names no file (`/`, or one
/// ending in `..`) has no sibling and is refused.
fn unique_sibling(path: &Path) -> Result<PathBuf, String> {
    static DRAWN: AtomicU64 = AtomicU64::new(0);
    let file_name = path.file_name().ok_or_else(|| {
        format!(
            "write dense execution policy {}: the path names no file",
            path.display()
        )
    })?;
    let seq = DRAWN.fetch_add(1, Ordering::Relaxed);
    let mut sibling = std::ffi::OsString::from(".");
    sibling.push(file_name);
    sibling.push(format!(".tmp.{}.{seq}", std::process::id()));
    Ok(path.with_file_name(sibling))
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
