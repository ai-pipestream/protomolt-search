//! Preflight checks and probes over the live shard state.

use std::path::{Path, PathBuf};

use tonic::Status;

use crate::node::{Bm25Shard, ShardState};
use crate::pb::CompactShardRequest;
use crate::vector::VectorIndex;

use super::super::{default_work_dir, manifest_backup_path, marker_path, MidRow};

pub(super) fn shard_field_fingerprints(shard: &Bm25Shard) -> (Vec<String>, Vec<u64>) {
    (0..shard.field_count())
        .map(|f| {
            (
                shard.field_name(f).to_string(),
                shard.analysis_fingerprint(f),
            )
        })
        .unzip()
}

pub(super) fn validate_partition_integer_column(
    shard: &Bm25Shard,
    column: &str,
) -> Result<usize, Status> {
    if let Some(ii) = shard.integer_index(column) {
        return Ok(ii);
    }
    let kind = if shard.numeric_index(column).is_some() {
        "a double column"
    } else if shard.facet_index(column).is_some() {
        "a facet column"
    } else {
        "not a column of this shard"
    };
    Err(Status::invalid_argument(format!(
        "partition_column {column:?} is {kind}; a partitioned compaction orders \
         by an integer column (--integer-fields, timestamps included)"
    )))
}

pub(super) fn resolve_wal_partition_column(
    bm25: &Bm25Shard,
    seg: &crate::segmented::SegmentedShard,
    requested: &str,
) -> Result<Option<String>, Status> {
    if requested.is_empty() {
        return Ok(None);
    }
    let ii = validate_partition_integer_column(bm25, requested)?;
    let sealed: u64 = seg
        .snapshot()
        .manifest()
        .segments
        .iter()
        .filter_map(|s| s.summary.as_ref())
        .flat_map(|summary| summary.int_columns.iter())
        .filter(|c| c.name == requested)
        .map(|c| c.present)
        .sum();
    let tail = seg.tail();
    let in_tail = (0..tail.next_doc_id()).any(|doc| tail.integer_value(ii, doc).is_some());
    if sealed == 0 && !in_tail {
        return Err(Status::failed_precondition(format!(
            "partition_column {requested:?}: no document of this shard carries it, so it \
             cannot order the rows"
        )));
    }
    Ok(Some(requested.to_string()))
}

pub(super) fn extract_column_tables(
    bm25: Option<&Bm25Shard>,
) -> Option<crate::reshard::ColumnTables> {
    macro_rules! column_tables {
        ($store:expr) => {{
            let s = $store;
            crate::reshard::ColumnTables {
                facets: (0..s.facet_count())
                    .map(|i| s.facet_name(i).to_string())
                    .collect(),
                numerics: (0..s.numeric_count())
                    .map(|i| s.numeric_name(i).to_string())
                    .collect(),
                map_facets: (0..s.map_facet_count())
                    .map(|i| s.map_facet_name(i).to_string())
                    .collect(),
                map_numerics: (0..s.map_numeric_count())
                    .map(|i| s.map_numeric_name(i).to_string())
                    .collect(),
                map_integers: (0..s.map_integer_count())
                    .map(|i| s.map_integer_name(i).to_string())
                    .collect(),
                map_unsigned_integers: (0..s.map_unsigned_integer_count())
                    .map(|i| s.map_unsigned_integer_name(i).to_string())
                    .collect(),
                integers: (0..s.integer_count())
                    .map(|i| s.integer_name(i).to_string())
                    .collect(),
                unsigned_integers: (0..s.unsigned_integer_count())
                    .map(|i| s.unsigned_integer_name(i).to_string())
                    .collect(),
                geo: (0..s.geo_count())
                    .map(|i| s.geo_name(i).to_string())
                    .collect(),
            }
        }};
    }
    match bm25 {
        Some(Bm25Shard::Building(s)) => Some(column_tables!(s)),
        Some(Bm25Shard::Segmented(s)) => Some(column_tables!(s)),
        None => None,
    }
}

pub(super) fn field_layers(
    shard: &crate::segmented::SegmentedShard,
) -> crate::reshard::FieldLayers {
    let names = |keeps: &dyn Fn(usize) -> bool| {
        (0..shard.field_count())
            .filter(|&f| keeps(f))
            .map(|f| shard.field_name(f).to_string())
            .collect()
    };
    crate::reshard::FieldLayers {
        positions: names(&|f| shard.field_has_positions(f)),
        sentences: names(&|f| shard.field_has_sentences(f)),
    }
}

pub(super) fn provider_descriptor(guard: &ShardState) -> (String, String) {
    guard
        .index
        .as_ref()
        .map(|index| {
            let d = index.descriptor();
            (d.backend_kind, d.scoring_fingerprint)
        })
        .unwrap_or_default()
}

pub(super) fn resolve_empty_work_dir(
    index_path: &Path,
    requested: &str,
) -> Result<PathBuf, Status> {
    let work_dir = if requested.is_empty() {
        default_work_dir(index_path)
    } else {
        PathBuf::from(requested)
    };
    if work_dir.exists()
        && std::fs::read_dir(&work_dir)
            .map_err(|e| Status::internal(format!("read {}: {e}", work_dir.display())))?
            .next()
            .is_some()
    {
        return Err(Status::failed_precondition(format!(
            "compaction work directory {} is not empty; a previous compaction left it — \
             inspect and remove it",
            work_dir.display()
        )));
    }
    Ok(work_dir)
}

/// Refuse a stale commit marker: one on disk while no cutover is pending its
/// closing flush. The shard serves what its catalog published and no Flush
/// acks a row while the marker is there; a run would write its own manifest
/// copy over any that marker's rollback restores.
pub(super) fn check_no_stranded_marker(index_path: &Path) -> Result<(), Status> {
    let marker = marker_path(index_path);
    let on_disk = marker.try_exists().map_err(|e| {
        Status::internal(format!(
            "check for the compaction marker {}: {e}",
            marker.display()
        ))
    })?;
    if !on_disk {
        return Ok(());
    }
    let root = crate::node::segments_root(index_path);
    Err(Status::failed_precondition(format!(
        "compaction marker {} is stale: no cutover is pending its closing flush, so the shard \
         serves what its catalog published and no Flush acks a row while the marker is there. \
         A new run would overwrite {}, the manifest copy that marker's rollback restores \
         where its cutover kept one, and a restart with the marker in place rolls back to the \
         catalog that cutover found and can drop the rows written since. Remove the marker, \
         and the copy if there is one, by hand and sync their directories, then retry",
        marker.display(),
        manifest_backup_path(&root).display()
    )))
}

pub(super) fn check_unclaimed_staged_segments<F>(
    index_path: &Path,
    mut is_leftover: F,
) -> Result<(), Status>
where
    F: FnMut(&str) -> bool,
{
    let root = crate::node::segments_root(index_path);
    if let Ok(entries) = std::fs::read_dir(root.join("segments")) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if is_leftover(&name) {
                return Err(Status::failed_precondition(format!(
                    "staged segment directory {} exists; a previous compaction left it \
                     — remove it before retrying",
                    entry.path().display()
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn check_tail_row_alignment(
    shard: &crate::segmented::SegmentedShard,
    guard: &ShardState,
) -> Option<MidRow> {
    let provider = guard.index.as_ref().and_then(VectorIndex::as_segmented)?;
    let documents = shard.tail().next_doc_id() as usize;
    let vectors = provider.tail().len();
    (documents != vectors).then_some(MidRow { documents, vectors })
}

pub(super) fn resolve_hnsw_sources(
    slot_offset: u64,
    backend_kind: &str,
    guard: &ShardState,
) -> Option<crate::reshard::HnswCompactionSources> {
    if backend_kind != crate::hnsw::HNSW {
        return None;
    }
    let provider = guard.index.as_ref().and_then(VectorIndex::as_segmented)?;
    crate::reshard::HnswCompactionSources::from_segment_set(slot_offset, provider.snapshot())
}

pub(super) fn validate_wal_preconditions(
    request: &CompactShardRequest,
    manifest: &crate::wal::WalManifest,
    analysis_addr: Option<&str>,
) -> Result<(), Status> {
    if request.build_threads != 0 || request.build_queue != 0 || request.build_memory != 0 {
        return Err(Status::invalid_argument(
            "build_threads, build_queue and build_memory bound the from-segments build of a \
             catalog without a WAL; this shard compacts from its log",
        ));
    }
    if manifest.preexisting_vectors > 0 || manifest.preexisting_documents > 0 {
        return Err(Status::failed_precondition(format!(
            "WAL generation {} began with {} preexisting vector(s) and {} preexisting \
             document(s) its log does not contain; compaction replays the log and would \
             drop them — rebuild the shard from source",
            manifest.generation, manifest.preexisting_vectors, manifest.preexisting_documents
        )));
    }
    if analysis_addr.is_none() {
        return Err(Status::unavailable(
            "no analysis backend configured for this shard (analysis_addr); compaction \
             re-analyzes every live document",
        ));
    }
    Ok(())
}

/// Probe atomic rename compatibility between `work_dir` and `wal_dir` up front
/// rather than discovering a cross-filesystem work directory at cutover.
pub(in crate::compaction) fn probe_same_filesystem(
    work_dir: &Path,
    wal_dir: &Path,
) -> Result<(), Status> {
    std::fs::create_dir_all(wal_dir)
        .map_err(|e| Status::internal(format!("mkdir {}: {e}", wal_dir.display())))?;
    let probe = work_dir.join(".fs-probe");
    let target = wal_dir.join(format!(".compact-probe-{}", std::process::id()));
    std::fs::write(&probe, b"probe")
        .map_err(|e| Status::internal(format!("write {}: {e}", probe.display())))?;
    let moved = std::fs::rename(&probe, &target);
    let _ = std::fs::remove_file(&probe);
    let _ = std::fs::remove_file(&target);
    moved.map_err(|e| {
        Status::failed_precondition(format!(
            "compaction work directory {} must be on the same filesystem as the WAL at {} (the \
             rewritten generation is renamed into place): {e}",
            work_dir.display(),
            wal_dir.display()
        ))
    })
}

/// Probe for hard links beside the index before anything is built: the
/// cutover keeps the live-docs sidecar by linking it.
pub(in crate::compaction) fn probe_hard_links(index_path: &Path) -> Result<(), Status> {
    let mut name = index_path.as_os_str().to_owned();
    name.push(format!(".link-probe-{}", std::process::id()));
    let probe = PathBuf::from(&name);
    name.push(".link");
    let link = PathBuf::from(name);
    let _ = std::fs::remove_file(&link);
    std::fs::write(&probe, b"probe")
        .map_err(|e| Status::internal(format!("write {}: {e}", probe.display())))?;
    let linked = std::fs::hard_link(&probe, &link);
    let _ = std::fs::remove_file(&link);
    let _ = std::fs::remove_file(&probe);
    linked.map_err(|e| {
        Status::failed_precondition(format!(
            "a compaction cutover keeps the live-docs sidecar {} as a hard link, and the \
             filesystem holding it refused one ({} -> {}: {e})",
            crate::node::live_docs_sidecar_path(index_path).display(),
            probe.display(),
            link.display()
        ))
    })
}
