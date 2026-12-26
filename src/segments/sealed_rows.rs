//! What the sealed rows of a set are, by digest: the generation a clustered
//! vector backend records of the shard it was built from.

use std::sync::OnceLock;

use super::*;

/// For each segment, the row its rows end before and the digest of every
/// row up to there. Worked out on first use, since a set never changes.
#[derive(Default)]
pub(super) struct SealedDigests(OnceLock<Vec<(u64, String)>>);

/// The digests of `segments`, each one's over the digest before it. A
/// segment counts by its first row, its rows and its images. Its tombstones
/// do not count: a delete leaves every row where it is.
fn chained(segments: &[SegmentMetadata]) -> Result<Vec<(u64, String)>, String> {
    let mut chain = Vec::with_capacity(segments.len());
    let mut before = String::new();
    for segment in segments {
        let mut digest = turbo_sha256::Sha256::new();
        digest.update(b"protomolt-search-sealed-rows-v1\0");
        digest.update(&segment.base_label.to_le_bytes());
        digest.update(&segment.rows.to_le_bytes());
        let images = [
            &segment.vector.sha256,
            &segment.exact_vectors.sha256,
            &segment.bm25.sha256,
        ];
        for text in images.into_iter().chain([&before]) {
            digest.update(&(text.len() as u64).to_le_bytes());
            digest.update(text.as_bytes());
        }
        before = digest.finish().to_hex();
        chain.push((segment.end_label_exclusive()?, before.clone()));
    }
    Ok(chain)
}

impl OpenedSegmentSet {
    fn sealed_digests(&self) -> Result<&[(u64, String)], String> {
        if let Some(chain) = self.sealed.0.get() {
            return Ok(chain);
        }
        let chain = chained(&self.manifest.segments)?;
        Ok(self.sealed.0.get_or_init(|| chain))
    }

    /// How many rows the set seals and their digest; `None` for an empty set.
    pub(crate) fn sealed_rows(&self) -> Result<Option<(u64, &str)>, String> {
        let last = self.sealed_digests()?.last();
        Ok(last.map(|(end, digest)| (*end, digest.as_str())))
    }

    /// The digest of the first `rows` rows; `None` when no segment ends there.
    pub(crate) fn sealed_digest_of(&self, rows: u64) -> Result<Option<&str>, String> {
        let chain = self.sealed_digests()?;
        let at = chain.binary_search_by_key(&rows, |(end, _)| *end);
        Ok(at.ok().map(|at| chain[at].1.as_str()))
    }
}
