//! The embedding a segment set's vectors came from, published with the
//! set so that a restart or a snapshot install under another model name
//! is refused instead of relabeling the stored vectors.

use super::*;
use crate::pb::VectorEmbedding;

/// Canonical protobuf `VectorEmbedding` and its checksum.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentEmbedding {
    pub protobuf: Vec<u8>,
    pub sha256: String,
    /// The operator wrote the record into a shard built before shards
    /// recorded one (`record-embedding`), and no seal has added vectors
    /// under it since: its model is the operator's word alone, and the
    /// operator may correct it. A record a node saved never has it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub by_operator: bool,
}

impl SegmentEmbedding {
    pub fn encode(embedding: &VectorEmbedding) -> Result<Self, String> {
        let protobuf = embedding.encode_to_vec();
        let value = Self {
            sha256: turbo_sha256::sha256(&protobuf).to_hex(),
            protobuf,
            by_operator: false,
        };
        value.decode()?;
        Ok(value)
    }

    /// The record `record-embedding` writes.
    pub(super) fn by_operator(embedding: &VectorEmbedding) -> Result<Self, String> {
        Ok(Self {
            by_operator: true,
            ..Self::encode(embedding)?
        })
    }

    pub fn decode(&self) -> Result<VectorEmbedding, String> {
        if self.sha256 != turbo_sha256::sha256(&self.protobuf).to_hex() {
            return Err("segment embedding checksum mismatch".into());
        }
        let value = VectorEmbedding::decode(self.protobuf.as_slice())
            .map_err(|e| format!("invalid segment embedding protobuf: {e}"))?;
        if value.encode_to_vec() != self.protobuf {
            return Err("segment embedding protobuf is not canonical".into());
        }
        crate::mapped_vector::check_embedding(&value)
            .map_err(|e| format!("segment embedding: {e}"))?;
        Ok(value)
    }
}

impl OpenedSegmentSet {
    /// The embedding the set's vectors came from, when the set records one.
    pub fn embedding(&self) -> Option<VectorEmbedding> {
        self.manifest
            .embedding
            .as_ref()
            .map(|held| held.decode().expect("validated at open"))
    }

    /// Whether any sealed segment holds vector rows.
    pub fn holds_vectors(&self) -> bool {
        (0..self.len()).any(|i| self.vector(i).is_some_and(|v| !v.is_empty()))
    }
}

/// Put `embedding` into `manifest`, the next manifest of `current`, for
/// vectors an update adds. The first record is final: a set that records
/// another embedding, or already holds vectors without one, is refused.
pub(super) fn record_embedding(
    current: &OpenedSegmentSet,
    manifest: &mut SegmentSetManifest,
    embedding: &VectorEmbedding,
) -> Result<(), String> {
    match current.embedding() {
        Some(held) if &held == embedding => Ok(()),
        Some(held) => Err(format!(
            "the segment set holds vectors of {}, not {}",
            crate::mapped_vector::describe(&held),
            crate::mapped_vector::describe(embedding)
        )),
        None if current.holds_vectors() => Err(
            "the segment set holds vectors with no recorded embedding; rebuild the shard".into(),
        ),
        None => {
            manifest.embedding = Some(SegmentEmbedding::encode(embedding)?);
            Ok(())
        }
    }
}

/// `manifest` publishes vectors a node added: a record the operator wrote
/// is the node's from now on too, and no longer the operator's to correct.
pub(super) fn vectors_added(manifest: &mut SegmentSetManifest) {
    if let Some(record) = manifest.embedding.as_mut() {
        record.by_operator = false;
    }
}

impl SegmentCatalog {
    /// Record the embedding the set's vectors came from, by the same atomic
    /// manifest publication used for rows. The first record is final: a
    /// set that records another embedding, or that already holds vectors
    /// without one, is refused.
    pub fn publish_embedding(
        &self,
        embedding: &VectorEmbedding,
    ) -> Result<Arc<OpenedSegmentSet>, String> {
        let _guard = self
            .update
            .lock()
            .map_err(|_| "segment update lock poisoned".to_string())?;
        self.check_disk_identity()?;
        let current = self.snapshot();
        match current.embedding() {
            Some(held) if &held == embedding => return Ok(current),
            Some(held) => {
                return Err(format!(
                    "the segment set holds vectors of {}, not {}",
                    crate::mapped_vector::describe(&held),
                    crate::mapped_vector::describe(embedding)
                ))
            }
            None if current.holds_vectors() => {
                return Err(
                    "the segment set holds vectors with no recorded embedding; rebuild the shard"
                        .into(),
                )
            }
            None => {}
        }
        let mut manifest = current.published_manifest();
        manifest.embedding = Some(SegmentEmbedding::encode(embedding)?);
        manifest.epoch = manifest
            .epoch
            .checked_add(1)
            .ok_or("segment catalog epoch overflow")?;
        self.publish(manifest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::embedding;

    fn catalog(tag: &str) -> (std::path::PathBuf, SegmentCatalog) {
        let root =
            std::env::temp_dir().join(format!("segment-embedding-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let catalog = SegmentCatalog::open(&root).unwrap();
        (root, catalog)
    }

    #[test]
    fn the_first_record_is_final_and_survives_a_reopen() {
        let (root, catalog) = catalog("final");
        catalog.publish_embedding(&embedding("model-a", 8)).unwrap();
        catalog.publish_embedding(&embedding("model-a", 8)).unwrap();
        let other = catalog.publish_embedding(&embedding("model-b", 8));
        let error = other.expect_err("another model over the record");
        assert!(
            error.contains("model-a") && error.contains("model-b"),
            "{error}"
        );
        drop(catalog);
        let reopened = SegmentCatalog::open(&root).unwrap();
        assert_eq!(
            reopened.snapshot().embedding(),
            Some(embedding("model-a", 8))
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_damaged_record_does_not_decode() {
        let mut record = SegmentEmbedding::encode(&embedding("model-a", 8)).unwrap();
        record.protobuf.push(0);
        assert!(record.decode().unwrap_err().contains("checksum"));
    }
}
