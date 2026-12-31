//! Recording, on a stopped shard, the embedding its vectors came from when
//! the shard was built before a shard recorded one.
//!
//! The operator names the model; nothing here can check that the name is
//! the model that made the vectors. A wrong name makes every later answer
//! wrong without a sign, which is why the record is never filled in by an
//! open, only by this explicit step.

use super::*;
use crate::pb::VectorEmbedding;

/// What recording an embedding did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordedEmbedding {
    /// The catalog records it now.
    Recorded,
    /// The catalog recorded this embedding already; nothing was written.
    AlreadyRecorded,
}

/// Record `embedding` as the one the vectors of the stopped shard at
/// `index_path` came from. Refused while another process on this host has
/// a file of the shard open, when the catalog records another embedding,
/// when the shard holds no vectors, when a stored vector is wider than the
/// embedding, when the shard's field binding names another embedding, and
/// when the catalog changes while this runs. The manifest is replaced
/// atomically: a stop leaves the old one or the new one.
pub fn record_embedding_offline(
    index_path: &Path,
    embedding: &VectorEmbedding,
) -> Result<RecordedEmbedding, String> {
    crate::mapped_vector::check_embedding(embedding)?;
    let root = crate::node::segments_root(index_path);
    let manifest = SegmentCatalog::read_manifest(&root)?
        .ok_or_else(|| format!("{} holds no segment catalog", index_path.display()))?;
    super::shard_in_use::refuse_if_in_use(index_path)?;
    let stated = crate::mapped_vector::describe(embedding);
    if let Some(held) = &manifest.embedding {
        let held = held.decode()?;
        if &held == embedding {
            return Ok(RecordedEmbedding::AlreadyRecorded);
        }
        return Err(format!(
            "the shard at {} records {} already, not {stated}; a record is never replaced",
            index_path.display(),
            crate::mapped_vector::describe(&held)
        ));
    }
    check_log_record(index_path, embedding, &stated)?;
    let set = OpenedSegmentSet::open_manifest(root.clone(), manifest.clone(), VectorLoad::Mapped)?;
    check_vectors_fit(&set, embedding, &stated)?;
    let mut next = manifest.clone();
    next.embedding = Some(SegmentEmbedding::encode(embedding)?);
    next.epoch = manifest
        .epoch
        .checked_add(1)
        .ok_or("catalog epoch overflow")?;
    if SegmentCatalog::read_manifest(&root)?.as_ref() != Some(&manifest) {
        return Err("the segment catalog changed while this ran; stop the shard first".into());
    }
    write_manifest_file(&SegmentCatalog::manifest_path(&root), &next)?;
    Ok(RecordedEmbedding::Recorded)
}

/// The shard's log, when it has one and it names an embedding, names this
/// one. A log from before shards recorded one names none.
fn check_log_record(
    index_path: &Path,
    embedding: &VectorEmbedding,
    stated: &str,
) -> Result<(), String> {
    let wal = crate::wal::wal_dir(index_path);
    let Some((_, generation)) =
        crate::wal::latest_gen(&wal).map_err(|e| format!("list {}: {e}", wal.display()))?
    else {
        return Ok(());
    };
    let log = crate::wal::read_manifest(&generation)
        .map_err(|e| format!("read the log manifest in {}: {e}", generation.display()))?;
    match log.embedding()? {
        Some(held) if &held != embedding => Err(format!(
            "the shard's log at {} names {}, not {stated}",
            generation.display(),
            crate::mapped_vector::describe(&held)
        )),
        _ => Ok(()),
    }
}

/// The set holds vectors, none wider than `embedding`, and its field
/// binding names no other embedding.
fn check_vectors_fit(
    set: &OpenedSegmentSet,
    embedding: &VectorEmbedding,
    stated: &str,
) -> Result<(), String> {
    if !set.holds_vectors() {
        return Err(
            "the shard holds no sealed vectors; its first seal of vectors records the \
             embedding by itself"
                .into(),
        );
    }
    let widest = (0..set.len())
        .filter_map(|i| set.vector(i).and_then(VectorIndex::dim_opt))
        .max()
        .unwrap_or(0);
    if widest > embedding.dims as usize {
        return Err(format!(
            "the shard's vectors have {widest} dimensions, more than the {} of {stated}",
            embedding.dims
        ));
    }
    let Some(stored) = set.binding() else {
        return Ok(());
    };
    let bound = crate::mapped_vector::decode(&stored.vector_binding, &stored.plan_fingerprint)
        .map_err(|e| format!("the shard's vector binding: {}", e.message()))?
        .and_then(|binding| binding.embedding);
    match bound {
        Some(bound) if &bound != embedding => Err(format!(
            "the shard's field binding names {}, not {stated}",
            crate::mapped_vector::describe(&bound)
        )),
        _ => Ok(()),
    }
}
