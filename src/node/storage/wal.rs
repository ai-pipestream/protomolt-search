//! Write-ahead log manifest validation, opening, and refusals of writes it can't take.

use super::held_rows::HeldInFiles;
use crate::node::*;
use crate::write_outcome::{a_part_is_stored, nothing_stored};

pub(in crate::node) fn wire_backend_config(
    config: &VectorBackendConfig,
) -> WireVectorBackendConfig {
    WireVectorBackendConfig {
        backend_kind: config.backend_kind.clone(),
        config_format: config.config_format.clone(),
        payload: config.payload.clone(),
    }
}

pub(in crate::node) fn internal_backend_config(
    config: WireVectorBackendConfig,
) -> Result<VectorBackendConfig, Status> {
    if config.backend_kind.trim().is_empty() {
        return Err(Status::invalid_argument("vector backend kind is required"));
    }
    if config.config_format.trim().is_empty() {
        return Err(Status::invalid_argument(
            "vector backend config format is required",
        ));
    }
    Ok(VectorBackendConfig {
        backend_kind: config.backend_kind,
        config_format: config.config_format,
        payload: config.payload,
    })
}

pub(in crate::node) fn wire_backend_descriptor(index: &VectorIndex) -> WireVectorBackendDescriptor {
    let descriptor = index.descriptor();
    WireVectorBackendDescriptor {
        backend_kind: descriptor.backend_kind,
        backend_version: descriptor.backend_version,
        dim: descriptor.dimension.unwrap_or(0) as u32,
        bits_per_dimension: descriptor.bits_per_dimension.unwrap_or(0),
        metric: descriptor.metric,
        score_direction: match descriptor.score_direction {
            ScoreDirection::HigherIsBetter => VectorScoreDirection::HigherIsBetter as i32,
            ScoreDirection::LowerIsBetter => VectorScoreDirection::LowerIsBetter as i32,
        },
        scoring_fingerprint: descriptor.scoring_fingerprint,
        quality_contract: match descriptor.quality_contract {
            QualityContract::ExhaustiveQuantized => {
                VectorQualityContract::ExhaustiveNativeScore as i32
            }
            QualityContract::ConfiguredAnn => VectorQualityContract::ConfiguredAnn as i32,
            QualityContract::ProbabilisticBound => VectorQualityContract::ProbabilisticBound as i32,
        },
        capabilities: descriptor
            .capabilities
            .into_iter()
            .map(|capability| capability.as_str().to_string())
            .collect(),
    }
}

/// Build the manifest describing the shard's current provider state and
/// dimension. An empty shard completes it lazily through backend configuration
/// or its first batch, before any records make the manifest immutable.
///
/// `preexisting` is the (vectors, documents) the shard already holds
/// that this generation's log will NOT contain — the installed image on
/// a snapshot rotation, or the whole shard when logging is enabled on an
/// already-populated index. Nonzero preexisting state marks the log as
/// partial history, which the reshard tool refuses (a log-only replay
/// would silently drop that state).
pub(crate) fn wal_manifest(
    index: Option<&VectorIndex>,
    config: &NodeConfig,
    generation: u64,
    preexisting: (u64, u64),
) -> wal::WalManifest {
    let backend_config = index.and_then(|index| index.backend_config().ok());
    wal::WalManifest {
        dim: index.map_or(0, |index| index.dim_opt().unwrap_or(0) as u32),
        vector_backend: backend_config
            .as_ref()
            .map_or_else(|| config.vector_backend.clone(), |c| c.backend_kind.clone()),
        vector_config_format: backend_config
            .as_ref()
            .map_or_else(String::new, |c| c.config_format.clone()),
        vector_config_payload: backend_config.map_or_else(Vec::new, |c| c.payload),
        collection: config.collection.clone(),
        slot_offset: config.slot_offset,
        generation,
        log_id: String::new(),
        earlier: Vec::new(),
        took_in: Vec::new(),
        made_from: None,
        after_loss: None,
        first_log_id: String::new(),
        bucket_bits: config.wal_buckets.trailing_zeros(),
        bucket_count: config.wal_buckets,
        preexisting_vectors: preexisting.0,
        preexisting_documents: preexisting.1,
        format_version: wal::FORMAT_VERSION,
        derived_fingerprint: config
            .derived
            .as_ref()
            .map(|declaration| declaration.fingerprint().to_string())
            .unwrap_or_default(),
        derived: config
            .derived
            .as_ref()
            .map(|declaration| declaration.config())
            .unwrap_or_default(),
        columns: Some(wal::ColumnTable::of_config(config)),
        vector_field: config.vector_field.clone(),
        vector_embedding: config
            .vector_embedding
            .as_ref()
            .map(prost::Message::encode_to_vec)
            .unwrap_or_default(),
    }
}

/// The rows the shard's catalog seals ([`sealed_row_tip`]). Panics on a
/// catalog whose rows cannot be established: a guess of 0 would cut the
/// log of a shard that sealed rows down to nothing.
fn catalog_row_tip(index_path: &Path) -> u64 {
    sealed_row_tip(index_path).unwrap_or_else(|error| panic!("wal reconciliation: {error}"))
}

/// The manifest of the newest log in `dir`, if there is one. That of a lost log may be
/// lost with it.
fn newest_manifest(dir: &Path) -> Result<Option<wal::WalManifest>, String> {
    let newest = wal::newest_gen(dir).map_err(|e| format!("scan WAL at {}: {e}", dir.display()))?;
    let Some(newest) = newest else {
        return Ok(None);
    };
    match wal::read_manifest(&newest.dir) {
        Err(_) if newest.is_lost => Ok(None),
        held => held
            .map(Some)
            .map_err(|e| format!("read WAL manifest at {}: {e}", newest.dir.display())),
    }
}

/// The WAL directory at `index_path` when its newest generation's
/// manifest names no collection: a log from before collections, which the
/// first named open adopts.
pub fn unnamed_log(index_path: &std::path::Path) -> Result<Option<std::path::PathBuf>, String> {
    let dir = wal::wal_dir(index_path);
    if !super::paths::probe_path_exists(&dir, "WAL directory")? {
        return Ok(None);
    }
    let Some(held) = newest_manifest(&dir)? else {
        return Ok(None);
    };
    Ok(held.collection.is_empty().then_some(dir))
}

/// A process whose configured shards name more than one collection opens
/// no log that names none: which collection such a log is of cannot be
/// told from the log, and the first open would write its own name into
/// it. Open the shard alone under its collection once (that writes the
/// name), then start the node with every collection.
pub fn refuse_unnamed_logs(shards: &[crate::config::ShardConfig]) -> Result<(), String> {
    let collections: std::collections::BTreeSet<&str> =
        shards.iter().map(|s| s.collection.as_str()).collect();
    if collections.len() < 2 {
        return Ok(());
    }
    for shard in shards.iter().filter(|s| s.wal && !s.collection.is_empty()) {
        let Some(index_path) = shard.index_path.as_deref() else {
            continue;
        };
        if let Some(dir) = unnamed_log(index_path)? {
            return Err(format!(
                "WAL at {} names no collection, and this node serves collections {:?}; a log \
                 from before collections is adopted only by a node of one collection: start \
                 the shard alone under {:?} once, then with the others",
                dir.display(),
                collections,
                shard.collection
            ));
        }
    }
    Ok(())
}

/// The WAL-resume checks as a returned error: a log whose manifest names
/// another collection, or records another derived-column declaration or
/// column table, fails the open naming the difference.
/// `NodeServiceImpl::open` runs this before `Self::new`, so the open
/// returns the error; through the direct constructor the same check in
/// [`wal::open_or_create`] fails the open before any cut, and the
/// constructor panics with it, as it does on every open error.
pub(in crate::node) fn check_wal_tables(
    index: Option<&VectorIndex>,
    config: &NodeConfig,
) -> Result<(), String> {
    if !config.wal {
        return Ok(());
    }
    let Some(index_path) = config.index_path.as_ref() else {
        return Ok(());
    };
    let dir = wal::wal_dir(index_path);
    if !super::paths::probe_path_exists(&dir, "WAL directory")? {
        return Ok(());
    }
    let Some(held) = newest_manifest(&dir)? else {
        return Ok(());
    };
    let vector_tip = index.map_or(0, |i| i.len() as u64);
    let fresh = wal_manifest(index, config, 0, (vector_tip, catalog_row_tip(index_path)));
    wal::check_manifest_tables(&held, &fresh).map_err(|e| format!("WAL at {}: {e}", dir.display()))
}

/// Open or create the shard's WAL at `<index_path>.wal/`, cutting it back to the
/// last durable point of the rows the catalog seals (`max(vector_tip, doc_tip)`)
/// and recording `preexisting_*` counts when initialized over an existing shard.
/// Concurrent cold-starts are idempotent via [`wal::open_over`]. A log
/// that cannot be opened or does not describe the catalog is the returned
/// error, a log of another collection among them, found before any cut.
pub(in crate::node) fn open_wal(
    index: Option<&VectorIndex>,
    config: &NodeConfig,
) -> Result<Option<WalWriter>, String> {
    if !config.wal {
        return Ok(None);
    }
    let index_path = config
        .index_path
        .as_ref()
        .expect("wal requires an index path");
    let vector_tip = index.map_or(0, |i| i.len() as u64);
    let doc_tip = catalog_row_tip(index_path);
    let dir = wal::wal_dir(index_path);
    let fresh = wal_manifest(index, config, 0, (vector_tip, doc_tip));
    let held = || Box::new(HeldInFiles::open(index_path)) as Box<dyn wal::HeldRows>;
    let mut writer = wal::open_over(&dir, vector_tip.max(doc_tip), fresh.clone(), held)
        .map_err(|e| format!("open WAL at {}: {e}", dir.display()))?;
    // A manifest from before collections is adopted by this collection;
    // open_over failed a log of another one before it cut anything.
    if writer.manifest().collection.is_empty() && !config.collection.is_empty() {
        writer.update_manifest(|m| m.collection = config.collection.clone());
    }
    // Verify derived-column declaration and column-table compatibility, adopting unset fields.
    if let Err(error) = wal::check_manifest_tables(writer.manifest(), &fresh) {
        panic!("WAL at {}: {error}", dir.display());
    }
    writer.update_manifest(|m| {
        if m.derived_fingerprint.is_empty() && m.derived.is_empty() {
            m.derived_fingerprint = fresh.derived_fingerprint.clone();
            m.derived = fresh.derived.clone();
        }
        if m.columns.is_none() {
            m.columns = fresh.columns.clone();
        }
    });
    let sealed_vectors = index.is_some_and(VectorIndex::holds_a_vector);
    settle_embedding(&mut writer, &fresh, sealed_vectors)?;
    if writer.manifest().bucket_count != config.wal_buckets {
        eprintln!(
            "wal: --wal-buckets={} ignored; the existing log at {} has bucket_count={}",
            config.wal_buckets,
            writer.dir().display(),
            writer.manifest().bucket_count
        );
    }
    // Without a row and a dimension the log belongs to no id range yet.
    writer.update_manifest(|m| {
        if m.dim == 0 {
            m.slot_offset = config.slot_offset;
        }
    });
    super::vector_state::complete_log(&mut writer, index)
        .map_err(|e| format!("complete WAL at {}: {e}", dir.display()))?;
    eprintln!("wal: logging to {}", writer.dir().display());
    Ok(Some(writer))
}

/// The log records the embedding its vectors come from. The open cut the
/// log back to the rows the catalog seals, so a log holds a vector only
/// when the catalog seals one (`sealed_vectors`) or an orderly stop kept
/// one behind the sealed rows. One without takes the embedding the node
/// states now, whatever an earlier open recorded; one with keeps its
/// record, and one this node states differently is refused.
fn settle_embedding(
    writer: &mut WalWriter,
    fresh: &wal::WalManifest,
    sealed_vectors: bool,
) -> Result<(), String> {
    let held = &writer.manifest().vector_embedding;
    if *held == fresh.vector_embedding {
        return Ok(());
    }
    let kept_vectors = writer.kept_rows().is_some_and(wal::KeptRows::hold_vectors);
    if !sealed_vectors && !kept_vectors {
        return writer
            .restate_embedding(fresh.vector_embedding.clone())
            .map_err(|e| format!("record the embedding in {}: {e}", writer.dir().display()));
    }
    if sealed_vectors && (held.is_empty() || fresh.vector_embedding.is_empty()) {
        // The catalog's record decides at open (open_embedding.rs); a log
        // from before the record names none.
        return Ok(());
    }
    // Kept vectors are in no catalog, so the log's record is the only one.
    let kept = if sealed_vectors {
        ""
    } else {
        " (vectors the last stop kept for this start)"
    };
    Err(format!(
        "WAL at {}: the log's vectors{kept} came from {}, but this node states {}; correct the \
         --vector-embedding-* settings to the log's embedding, or rebuild the shard",
        writer.dir().display(),
        wal::describe_embedding(held),
        wal::describe_embedding(&fresh.vector_embedding)
    ))
}

/// Refuse a write because of `error`, a step of the shard's files. Nothing of it is stored,
/// so the client can send it again.
pub(in crate::node) fn refuse_unstored(what: &str, error: &std::io::Error) -> Status {
    if error.kind() == std::io::ErrorKind::InvalidInput {
        return nothing_stored(Status::invalid_argument(format!(
            "this shard can't {what}: {error}. Nothing of it is stored"
        )));
    }
    // Held until the plane hears of the log (`WalWriter::hold_for_the_plane`).
    if error.kind() == std::io::ErrorKind::WouldBlock {
        return nothing_stored(Status::unavailable(format!(
            "this shard can't {what} yet: {error}"
        )));
    }
    nothing_stored(Status::unavailable(format!(
        "this shard can't {what} at the moment: {error}. Nothing of it is stored; send it again"
    )))
}

/// `error` of a call that has stored rows already: `earlier` ones by the tries before this one,
/// and `added` ones from `first_id` on by this. A client that sent all of it again as a new
/// call would have them twice, so the code no longer invites it to.
pub(in crate::node) fn stored_a_part(
    error: Status,
    earlier: u64,
    added: u64,
    first_id: u64,
) -> Status {
    let whose = match (earlier, added) {
        (0, 0) => return error,
        (0, _) => format!(", from id {first_id} on"),
        (_, 0) => ", all by earlier tries".into(),
        _ => format!(", {earlier} by earlier tries and the others from id {first_id} on"),
    };
    let code = match error.code() {
        tonic::Code::Unavailable => tonic::Code::Aborted,
        code => code,
    };
    let message = format!(
        "{} rows of this call are stored{whose}; send only those behind them. The next one \
         failed: {}",
        earlier + added,
        error.message()
    );
    a_part_is_stored(&error, code, &message)
}

/// Have the records of a write in the shard's log, before the shard applies it. `None`
/// without a log. The caller ends it with [`settle`].
pub(in crate::node) fn stage(
    wal_slot: &mut Option<WalWriter>,
    ops: impl IntoIterator<Item = wal_record::Op>,
) -> Result<Option<wal::Staged>, Status> {
    let Some(wal) = wal_slot.as_mut() else {
        return Ok(None);
    };
    let staged = wal.stage(ops);
    staged
        .map(Some)
        .map_err(|error| refuse_unstored("log the write", &error))
}

/// Keep the records of a write that the shard `has_applied`, and take the others back.
pub(in crate::node) fn settle(
    wal_slot: &mut Option<WalWriter>,
    staged: Option<wal::Staged>,
    has_applied: bool,
) {
    let (Some(wal), Some(staged)) = (wal_slot.as_mut(), staged) else {
        return;
    };
    match has_applied {
        true => wal.commit(staged),
        false => wal.withdraw(staged),
    }
}

/// [`settle`] for an applied write with vectors of `dim`.
pub(in crate::node) fn settle_vectors(
    guard: &mut ShardState,
    staged: Option<wal::Staged>,
    dim: usize,
) -> Result<(), Status> {
    let (Some(wal), Some(staged)) = (guard.wal.as_mut(), staged) else {
        return Ok(());
    };
    let config = guard.index.as_ref().map(VectorIndex::backend_config);
    match config {
        Some(Ok(config)) => {
            wal.commit_vectors(staged, dim as u32, &config);
            Ok(())
        }
        Some(Err(error)) => {
            wal.commit(staged);
            Err(Status::internal(format!(
                "the vectors are stored, but not how: read vector backend config: {error}"
            )))
        }
        None => {
            wal.commit(staged);
            Ok(())
        }
    }
}

/// Refuse vectors that the log can't hold beside those it has.
pub(in crate::node) fn check_log_takes_dimension(
    guard: &ShardState,
    dim: usize,
) -> Result<(), Status> {
    match guard.wal.as_ref() {
        Some(wal) if !wal.takes_dimension(dim as u32) => Err(Status::failed_precondition(format!(
            "the log of this shard at {} holds vectors of dimension {}, so it takes none of \
             dimension {dim}; rebuild the shard to change it",
            wal.dir().display(),
            wal.manifest().dim
        ))),
        _ => Ok(()),
    }
}

#[cfg(all(test, unix))]
#[path = "wal_open_tests.rs"]
mod tests;
