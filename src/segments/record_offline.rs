//! Recording, on a stopped shard, the embedding its vectors came from when
//! the shard was built before a shard recorded one.
//!
//! The operator names the model; nothing here can check that the name is
//! the model that made the vectors. A wrong name makes every later answer
//! wrong without a sign, which is why the record is never filled in by an
//! open, only by this explicit step.

use super::*;
use std::collections::BTreeSet;

use super::shard_in_use::Unseen;
use crate::pb::VectorEmbedding;

/// What recording an embedding did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordedEmbedding {
    /// The catalog records it now.
    Recorded,
    /// The catalog recorded this embedding already; nothing was written.
    AlreadyRecorded,
}

/// What the operator states: the embedding, the width of the vectors the
/// shard stores (less than the embedding's for shortened vectors), and the
/// host's process table, `/proc`.
#[derive(Debug, Clone, Copy)]
pub struct OfflineRecord<'a> {
    pub embedding: &'a VectorEmbedding,
    pub stored_dims: u32,
    pub proc_root: &'a Path,
    /// The model of a record the operator wrote by mistake, to correct: it
    /// must be the one the shard records, and no seal may have added
    /// vectors under it since.
    pub replaces: Option<&'a str>,
}

/// The outcome, and the processes that could not be looked into, none of
/// which runs like a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recording {
    pub outcome: RecordedEmbedding,
    pub unseen: Unseen,
}

/// Record `request.embedding` as the one the vectors of the stopped shard at
/// `index_path` came from. Refused while a compaction's commit is unsettled,
/// while another run holds the catalog, while another process on this host
/// has a file of the shard open or runs like a node and can't be looked
/// into, when the catalog or the log records another embedding, when the
/// shard holds no vectors or vectors of another width than
/// `request.stored_dims`, when the shard's field binding names another
/// embedding, and when the catalog changes while this runs. The manifest is
/// replaced atomically, with the old one's owner and mode: a stop leaves the
/// old one or the new one.
pub fn record_embedding_offline(
    index_path: &Path,
    request: OfflineRecord<'_>,
) -> Result<Recording, String> {
    let embedding = request.embedding;
    crate::mapped_vector::check_embedding(embedding)?;
    let root = crate::node::segments_root(index_path);
    let manifest = SegmentCatalog::read_manifest(&root)?
        .ok_or_else(|| format!("{} holds no segment catalog", index_path.display()))?;
    refuse_unsettled_compaction(index_path)?;
    let _lock = lock_catalog(&root)?;
    let unseen = super::shard_in_use::refuse_if_in_use(request.proc_root, index_path)?;
    let done = |outcome| Recording {
        outcome,
        unseen: unseen.clone(),
    };
    let stated = crate::mapped_vector::describe(embedding);
    if check_held_record(index_path, &manifest, &request, &stated)? {
        return Ok(done(RecordedEmbedding::AlreadyRecorded));
    }
    check_log_record(index_path, embedding, &stated)?;
    let set = OpenedSegmentSet::open_manifest(root.clone(), manifest.clone(), VectorLoad::Mapped)?;
    check_vectors_fit(&set, &request, &stated)?;
    write_record(&root, &manifest, embedding)?;
    Ok(done(RecordedEmbedding::Recorded))
}

/// Whether the shard records `request.embedding` already. A record of
/// another embedding is refused, unless the operator wrote it and names its
/// model in `request.replaces`; `replaces` over no record is refused.
fn check_held_record(
    index_path: &Path,
    manifest: &SegmentSetManifest,
    request: &OfflineRecord<'_>,
    stated: &str,
) -> Result<bool, String> {
    let shard = index_path.display();
    let Some(record) = &manifest.embedding else {
        return match request.replaces {
            Some(old) => Err(format!(
                "the shard at {shard} records no embedding, so --replaces={old} replaces nothing"
            )),
            None => Ok(false),
        };
    };
    let held = record.decode()?;
    let described = crate::mapped_vector::describe(&held);
    if &held == request.embedding {
        return Ok(true);
    }
    match request.replaces {
        None if record.by_operator => Err(format!(
            "the shard at {shard} records {described}, not {stated}; to correct a record \
             written by hand, name its model with --replaces={}",
            held.model
        )),
        None => Err(format!(
            "the shard at {shard} records {described}, not {stated}; a node saved that \
             record, and it is never replaced"
        )),
        Some(_) if !record.by_operator => Err(format!(
            "the shard at {shard} records {described}, which a node saved with vectors it \
             wrote, so --replaces can't change it; rebuild the shard"
        )),
        Some(old) if old != held.model => Err(format!(
            "the shard at {shard} records {described}, not model {old:?} that --replaces \
             names; nothing written"
        )),
        Some(_) => Ok(false),
    }
}

/// A compaction cut off after its commit began leaves a marker, and the
/// next open finishes or undoes it, taking back a record written meanwhile.
fn refuse_unsettled_compaction(index_path: &Path) -> Result<(), String> {
    let marker = crate::compaction::marker_path(index_path);
    if std::fs::symlink_metadata(&marker).is_ok() {
        return Err(format!(
            "a compaction of the shard was cut off ({} is there), and the next open settles it \
             and would undo a record written now; start the node once with its old settings, \
             stop it, and run this again",
            marker.display()
        ));
    }
    Ok(())
}

/// Hold the catalog's directory for this run, so two runs at once don't both
/// write.
fn lock_catalog(root: &Path) -> Result<std::fs::File, String> {
    let dir = std::fs::File::open(root).map_err(|e| format!("open {}: {e}", root.display()))?;
    dir.try_lock().map_err(|e| match e {
        std::fs::TryLockError::WouldBlock => {
            format!("another run holds {}; let it finish first", root.display())
        }
        std::fs::TryLockError::Error(e) => format!("lock {}: {e}", root.display()),
    })?;
    Ok(dir)
}

/// Replace the manifest with one that records `embedding`, once more sure
/// that nothing changed it, and give it the old one's owner and mode.
fn write_record(
    root: &Path,
    manifest: &SegmentSetManifest,
    embedding: &VectorEmbedding,
) -> Result<(), String> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let mut next = manifest.clone();
    next.embedding = Some(SegmentEmbedding::by_operator(embedding)?);
    next.epoch = manifest
        .epoch
        .checked_add(1)
        .ok_or("catalog epoch overflow")?;
    if SegmentCatalog::read_manifest(root)?.as_ref() != Some(manifest) {
        return Err("the segment catalog changed while this ran; stop the shard first".into());
    }
    let path = SegmentCatalog::manifest_path(root);
    let old = std::fs::metadata(&path).map_err(|e| format!("stat {}: {e}", path.display()))?;
    write_manifest_file(&path, &next)?;
    std::os::unix::fs::chown(&path, Some(old.uid()), Some(old.gid()))
        .map_err(|e| format!("give {} its old owner: {e}", path.display()))?;
    let mode = std::fs::Permissions::from_mode(old.mode() & 0o7777);
    std::fs::set_permissions(&path, mode)
        .map_err(|e| format!("give {} its old mode: {e}", path.display()))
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

/// The set holds vectors, all of the stated stored width and none wider
/// than the embedding, and its field binding names no other embedding.
fn check_vectors_fit(
    set: &OpenedSegmentSet,
    request: &OfflineRecord<'_>,
    stated: &str,
) -> Result<(), String> {
    let embedding = request.embedding;
    if !set.holds_vectors() {
        return Err(
            "the shard holds no sealed vectors; its first seal of vectors records the \
             embedding by itself"
                .into(),
        );
    }
    let widths: BTreeSet<usize> = (0..set.len())
        .filter_map(|i| set.vector(i).and_then(VectorIndex::dim_opt))
        .collect();
    let stored = request.stored_dims as usize;
    if widths.iter().any(|width| *width != stored) {
        return Err(format!(
            "the shard's vectors have {widths:?} dimensions, not the {stored} of --stored-dims"
        ));
    }
    if request.stored_dims > embedding.dims {
        return Err(format!(
            "--stored-dims {stored} is more than the {} dimensions of {stated}",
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
