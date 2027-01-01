//! Snapshot repository export and chunked file streaming.

#[cfg(test)]
use crate::compaction::segment_staging_hook::{self, Point};
use crate::node::*;

/// Send `path` onto a snapshot stream in [`SNAPSHOT_STREAM_CHUNK`]
/// pieces. False when the receiver hung up or the file could not be read
/// (the receiver then sees a truncated artifact and refuses it by hash).
pub(in crate::node) async fn stream_file(
    tx: &mpsc::Sender<Result<SnapshotChunk, Status>>,
    path: &Path,
) -> bool {
    use tokio::io::AsyncReadExt;
    let mut file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(e) => {
            let _ = tx
                .send(Err(Status::internal(format!(
                    "read {}: {e}",
                    path.display()
                ))))
                .await;
            return false;
        }
    };
    let mut buf = vec![0u8; SNAPSHOT_STREAM_CHUNK];
    loop {
        match file.read(&mut buf).await {
            Ok(0) => return true,
            Ok(n) => {
                let chunk = SnapshotChunk {
                    payload: Some(snapshot_chunk::Payload::Data(buf[..n].to_vec())),
                };
                if tx.send(Ok(chunk)).await.is_err() {
                    return false;
                }
            }
            Err(e) => {
                let _ = tx
                    .send(Err(Status::internal(format!(
                        "read {}: {e}",
                        path.display()
                    ))))
                    .await;
                return false;
            }
        }
    }
}

/// Snapshot stream chunk: 1 MiB keeps messages far under
/// [`crate::MAX_MESSAGE_BYTES`] while amortizing per-message overhead.
pub const SNAPSHOT_STREAM_CHUNK: usize = 1024 * 1024;

/// The serving catalog's published artifacts and the standalone images
/// that still belong to a segmented generation, as `(snapshot name, path)`.
fn segment_sources(
    guard: &ShardState,
    index_path: &Path,
) -> Result<Vec<(String, PathBuf)>, Status> {
    let mut sources: Vec<(String, PathBuf)> = Vec::new();
    let root = segments_root(index_path);
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        return Err(Status::internal("segment snapshot has no serving catalog"));
    };
    let manifest = root.join("segments.json");
    if !is_file_to_export(&manifest)? {
        return Err(Status::failed_precondition(format!(
            "a snapshot holds the sealed rows, and this shard has none yet: {} rows are not \
             sealed. Send the vector that a document waits for, or, on a \
             shard that has held no vector, call Flush to seal the documents as they are",
            unsealed_rows(guard)
        )));
    }
    sources.push((format!("{CATALOG_DIR}/segments.json"), manifest));
    // Compaction can stage new segments while the serving catalog is
    // pinned. Copy only its published artifacts, never staging files or
    // retired segments discovered by walking the directory tree.
    for metadata in &shard.snapshot().manifest().segments {
        let directory = format!("segments/{}", metadata.segment_id);
        sources.push((
            format!("{CATALOG_DIR}/{directory}/segment.json"),
            root.join(&directory).join("segment.json"),
        ));
        for artifact in [
            Some(&metadata.vector),
            Some(&metadata.exact_vectors),
            Some(&metadata.bm25),
            Some(&metadata.live_docs),
            metadata.multi_res.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            if !artifact.file.is_empty() {
                let name = format!("{directory}/{}", artifact.file);
                sources.push((format!("{CATALOG_DIR}/{name}"), root.join(name)));
            }
        }
    }
    for (name, path) in [
        ("vector.index", index_path.to_path_buf()),
        ("vectors.f32", exact_vector_sidecar_path(index_path)),
        ("live-docs.bin", live_docs_sidecar_path(index_path)),
    ] {
        if name == "vectors.f32" && !guard.index.as_ref().is_none_or(sealed_vectors_alone) {
            continue;
        }
        // A standalone image from before the first seal is obsolete
        // once sealed vector images define the serving generation.
        if (name == "vector.index" || name == "vectors.f32")
            && matches!(guard.bm25.as_ref(), Some(Bm25Shard::Segmented(shard))
                if (0..shard.snapshot().len()).any(|i| shard.snapshot().vector(i).is_some()))
        {
            continue;
        }
        if is_file_to_export(&path)? {
            sources.push((name.to_string(), path));
        }
    }
    Ok(sources)
}

/// Whether the exact vectors beside the index are those of sealed rows. An
/// index without a vector has none, and those of the tail go with its rows.
fn sealed_vectors_alone(index: &VectorIndex) -> bool {
    let tail = index.as_segmented().map_or(0, |index| index.tail().len());
    !index.is_empty() && tail == 0
}

/// Whether a shard file is there to export. Only "not found" is absence:
/// a stat error or a link to a missing target refuses the export, because
/// a snapshot written without the live-docs overlay brings deleted rows
/// back where it is installed.
fn is_file_to_export(path: &Path) -> Result<bool, Status> {
    if !probe_path_exists(path, "snapshot source").map_err(Status::failed_precondition)? {
        return Ok(false);
    }
    std::fs::metadata(path)
        .map(|entry| entry.is_file())
        .map_err(|e| Status::failed_precondition(format!("inspect {}: {e}", path.display())))
}

/// Copy and hash every source into `directory`, then fsync each directory
/// written. Returns the artifacts and their total bytes.
fn copy_sources(
    sources: &[(String, PathBuf)],
    directory: &Path,
) -> Result<(Vec<repo::Artifact>, u64), Status> {
    let mut artifacts = Vec::with_capacity(sources.len());
    let mut bytes = 0u64;
    for (name, source) in sources {
        let artifact = repo::copy_and_hash(source, &directory.join(name), name)
            .map_err(|e| Status::internal(format!("copy {}: {e}", source.display())))?;
        bytes += artifact.bytes;
        artifacts.push(artifact);
    }
    let mut synced = std::collections::BTreeSet::new();
    for artifact in &artifacts {
        let path = directory.join(&artifact.file);
        if let Some(parent) = path.parent() {
            if synced.insert(parent.to_path_buf()) {
                crate::postings::fsync_parent(&path)
                    .map_err(|e| Status::internal(format!("fsync {}: {e}", parent.display())))?;
            }
        }
    }
    Ok((artifacts, bytes))
}

/// Whether the shard has no row and an empty log, which is its first one.
pub(in crate::node) fn has_only_begun(guard: &ShardState) -> bool {
    let begins = |wal: &WalWriter| !wal.first_log_id().is_empty() && wal.high_watermark() == 0;
    guard.wal.as_ref().is_some_and(begins) && physical_rows(guard) == 0
}

impl NodeServiceImpl {
    /// The analyzer that the rows name for each text field, in field-table
    /// order: `None` for a field that has text and no name for its analyzer,
    /// and 0 for one that no row uses. Empty without a store.
    pub fn named_analyzers(&self) -> Vec<Option<u64>> {
        let guard = read_shard(&self.state);
        let named = |bm25: &Bm25Shard| {
            (0..bm25.field_count())
                .map(|f| (!bm25.leaves_unnamed(f)).then(|| bm25.analysis_fingerprint(f)))
                .collect()
        };
        guard.bm25.as_ref().map_or_else(Vec::new, named)
    }

    pub(in crate::node) fn analysis_fingerprints_of(guard: &ShardState) -> Vec<u64> {
        guard.bm25.as_ref().map_or_else(Vec::new, |bm25| {
            (0..bm25.field_count())
                .map(|f| bm25.analysis_fingerprint(f))
                .collect()
        })
    }

    /// Write down that the shard has every record of `logs`, each up to its end
    /// (`WalManifest::took_in`). A shard that has records `past_the_end` of the
    /// last one, from a round of its catch-up cut off before its place was noted,
    /// is not quiet there: a copy that stands at that end lacks them.
    #[cfg(feature = "net")]
    pub(crate) fn takes_in(
        &self,
        logs: Vec<crate::wal::EarlierLog>,
        past_the_end: bool,
    ) -> Result<(), String> {
        if logs.is_empty() {
            return Ok(());
        }
        let under_a_plane = self.under_a_plane();
        let mut guard = crate::node::write_shard(&self.state);
        // The copy takes the shard over: no record of a client before the plane
        // has heard that the log takes records again (`WalWriter::hold_for_the_plane`).
        let noted = (guard.wal.as_mut()).map(|wal| {
            wal.takes_in(logs)?;
            if past_the_end {
                wal.end_quiet();
            }
            if under_a_plane {
                wal.hold_for_the_plane();
            }
            std::io::Result::Ok(())
        });
        noted
            .unwrap_or(Ok(()))
            .map_err(|error| format!("name the logs that the shard has taken in: {error}"))
    }

    /// Sealed immutable segments of the shard: the catalog's parts, zero
    /// for a heap store or an empty shard.
    pub fn immutable_segments(&self) -> u32 {
        let guard = read_shard(&self.state);
        match guard.bm25.as_ref() {
            Some(Bm25Shard::Segmented(shard)) => shard.sealed_parts() as u32,
            _ => 0,
        }
    }

    /// The first log of the shard, or nothing if nobody knows it
    /// (`WalManifest::first_log_id`).
    pub fn first_log_id(&self) -> String {
        let guard = read_shard(&self.state);
        let wal = guard.wal.as_ref();
        wal.map_or_else(String::new, |wal| wal.first_log_id().to_string())
    }

    /// Whether the shard has no rows, not even deleted ones.
    pub fn is_empty(&self) -> bool {
        physical_rows(&read_shard(&self.state)) == 0
    }

    /// Whether the shard has only just begun, without a row and with an empty log.
    pub fn is_new(&self) -> bool {
        has_only_begun(&read_shard(&self.state))
    }

    /// Export a consistent snapshot: flush, copy the sealed rows into
    /// `directory` under the seal mutex and shard read lock, and write the
    /// snapshot manifest. A row that waits for its vector stays in the shard
    /// as it is; the manifest says how many rows the snapshot lacks, and the
    /// log brings them to a copy of it.
    pub fn export_snapshot_blocking(
        &self,
        directory: &Path,
    ) -> Result<ExportSnapshotResponse, Status> {
        read_shard(&self.state).check_index_owned_write()?;
        let index_path = self.config.index_path.clone().ok_or_else(|| {
            Status::failed_precondition(
                "shard has no persistence path (index_path); a snapshot export needs one",
            )
        })?;
        if directory.as_os_str().is_empty() {
            return Err(Status::invalid_argument("ExportSnapshot needs a directory"));
        }
        std::fs::create_dir_all(directory).map_err(|e| {
            Status::internal(format!("create repository {}: {e}", directory.display()))
        })?;
        let entries = std::fs::read_dir(directory)
            .map_err(|e| Status::internal(format!("read {}: {e}", directory.display())))?
            .count();
        if entries > 0 {
            return Err(Status::invalid_argument(format!(
                "repository directory {} is not empty ({entries} entries); a snapshot is \
                 exported into an empty directory only",
                directory.display()
            )));
        }
        self.flush_whole_rows()?;
        let started = std::time::Instant::now();
        // Attempt 1 is lock-free. A seal writes with the shard lock free, so
        // steady ingest can dirty a fresh tail during every seal, and a row
        // can be open. The second one then holds the mutation gate, so
        // appends pause for a single small seal, and takes what is sealed.
        let (manifest, bytes) = match self.export_if_flushed(&index_path, directory)? {
            Some(copy) => copy,
            None => self.export_sealed_rows(&index_path, directory)?,
        };
        let copy_millis = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        let (manifest_path, manifest_sha256) = repo::write_manifest(directory, &manifest)
            .map_err(|e| Status::internal(format!("write manifest: {e}")))?;
        crate::postings::fsync_parent(&manifest_path)
            .map_err(|e| Status::internal(format!("fsync {}: {e}", directory.display())))?;
        Ok(ExportSnapshotResponse {
            manifest: Some(manifest.to_pb()),
            manifest_path: manifest_path.display().to_string(),
            manifest_sha256,
            copy_millis,
            bytes,
        })
    }

    /// Export the rows that are sealed after one more flush, and count the
    /// others.
    fn export_sealed_rows(
        &self,
        index_path: &Path,
        directory: &Path,
    ) -> Result<(RepositoryManifest, u64), Status> {
        // Nothing is written while the rows of the last stop come back, and
        // whoever brings them holds the gate for as long as that takes.
        let coming_back = read_shard(&self.state).rows_in_the_log().is_some();
        let _mutation = (!coming_back).then(|| self.mutation_gate.blocking_write());
        self.flush_whole_rows()?;
        #[cfg(test)]
        segment_staging_hook::run_in_call(Point::ExportFlushed, self, index_path)?;
        let _sealing = self.seal_lock.lock().expect("seal lock poisoned");
        let guard = read_shard(&self.state);
        guard.check_catalog_publication()?;
        // Rows that are back can have been sealed since that flush, which
        // writes no overlay.
        let live_docs = live_docs_sidecar_path(index_path);
        persist_live_docs(&guard, &live_docs, self.config.slot_offset)?;
        self.export_locked(&guard, index_path, directory)
    }

    /// Check after acquiring the seal fence and state guard. A mutation
    /// between Flush and copy requires another flush, including without WAL.
    pub(in crate::node) fn export_if_flushed(
        &self,
        index_path: &Path,
        directory: &Path,
    ) -> Result<Option<(RepositoryManifest, u64)>, Status> {
        let _sealing = self.seal_lock.lock().expect("seal lock poisoned");
        let guard = read_shard(&self.state);
        guard.check_index_owned_write()?;
        guard.check_catalog_publication()?;
        if !guard.files_current || guard.wal.as_ref().is_some_and(|wal| wal.is_dirty()) {
            return Ok(None);
        }
        self.export_locked(&guard, index_path, directory).map(Some)
    }

    /// The copy itself, under whichever lock the caller holds.
    pub(in crate::node) fn export_locked(
        &self,
        guard: &ShardState,
        index_path: &Path,
        directory: &Path,
    ) -> Result<(RepositoryManifest, u64), Status> {
        guard.check_index_owned_write()?;
        let sources = segment_sources(guard, index_path)?;
        let (artifacts, bytes) = copy_sources(&sources, directory)?;
        let (backend_kind, scoring_fingerprint, dim) = match guard.index.as_ref() {
            Some(index) => {
                let descriptor = index.descriptor();
                (
                    descriptor.backend_kind,
                    descriptor.scoring_fingerprint,
                    index.dim_opt().unwrap_or(0) as u32,
                )
            }
            None => (self.config.vector_backend.clone(), String::new(), 0),
        };
        let sealed = SealedRows::of(guard, self.config.slot_offset);
        let (wal_generation, wal_high_watermark, wal_clocked) =
            guard.wal.as_ref().map_or((0, 0, false), |wal| {
                (wal.generation(), wal.durable_clock(), true)
            });
        let of_log = |id: fn(&WalWriter) -> &str| {
            let wal = guard.wal.as_ref();
            wal.map_or_else(String::new, |wal| id(wal).to_string())
        };
        let wal_log_id = of_log(WalWriter::log_id);
        let wal_first_log_id = of_log(WalWriter::first_log_id);
        let wal_earlier_logs =
            (guard.wal.as_ref()).map_or_else(Vec::new, |wal| wal.earlier().to_vec());
        let wal_took_in =
            (guard.wal.as_ref()).map_or_else(Vec::new, |wal| wal.manifest().passed_through());
        Ok((
            RepositoryManifest {
                format_version: if artifacts.iter().any(|artifact| {
                    artifact.file == "vectors.multi" || artifact.file.ends_with("/vectors.multi")
                }) {
                    repo::RETAINED_FORMAT_VERSION
                } else {
                    repo::FORMAT_VERSION
                },
                layout: LAYOUT_SEGMENTS.to_string(),
                backend_kind,
                scoring_fingerprint,
                dim,
                slot_offset: self.config.slot_offset,
                collection: self.config.collection.clone(),
                vector_rows: sealed.vectors,
                document_rows: sealed.documents,
                live_rows: sealed.live,
                unsealed_rows: unsealed_rows(guard),
                analysis_fingerprints: Self::analysis_fingerprints_of(guard),
                wal_generation,
                wal_high_watermark,
                wal_clocked,
                wal_log_id,
                wal_earlier_logs,
                wal_took_in,
                wal_first_log_id,
                artifacts,
            },
            bytes,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::is_file_to_export;

    /// The export flushes first, which rewrites the overlay, so the probe
    /// is pinned here: a file is exported, a missing one is absent, and a
    /// link that cannot be followed refuses by path.
    #[test]
    fn a_source_that_cannot_be_read_refuses_the_export() {
        let dir = std::env::temp_dir().join(format!("export-probe-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("live-docs.bin");
        assert!(!is_file_to_export(&file).unwrap());
        std::fs::write(&file, b"overlay").unwrap();
        assert!(is_file_to_export(&file).unwrap());
        std::fs::remove_file(&file).unwrap();
        std::os::unix::fs::symlink(&file, &file).unwrap();
        let refusal = is_file_to_export(&file).unwrap_err();
        assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
        assert!(
            refusal.message().contains(&file.display().to_string()),
            "{refusal}"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
