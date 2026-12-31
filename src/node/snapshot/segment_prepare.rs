//! Validate every incoming segment view before replacing the serving generation.

use crate::node::*;
use crate::segments::OpenedSegmentSet;

pub(super) struct SegmentPaths {
    pub(super) catalog: PathBuf,
    pub(super) vector: PathBuf,
    pub(super) exact: PathBuf,
    pub(super) live: PathBuf,
    pub(super) retained: PathBuf,
}

impl SegmentPaths {
    pub(super) fn staged(directory: &Path) -> Self {
        Self {
            catalog: directory.join(CATALOG_DIR),
            vector: directory.join("vector.index"),
            exact: directory.join("vectors.f32"),
            live: directory.join("live-docs.bin"),
            retained: directory.join(crate::multi_res::FILE_NAME),
        }
    }

    pub(super) fn installed(path: &Path) -> Self {
        Self {
            catalog: segments_root(path),
            vector: path.to_path_buf(),
            exact: exact_vector_sidecar_path(path),
            live: live_docs_sidecar_path(path),
            retained: crate::multi_res::sidecar_path(path),
        }
    }

    /// What a generation can have beside its catalog.
    pub(super) fn beside_catalog(&self) -> [PathBuf; 5] {
        [
            self.vector.clone(),
            self.exact.clone(),
            self.live.clone(),
            self.retained.clone(),
            crate::multi_res_storage::declaration_path(&self.retained),
        ]
    }
}

pub(super) struct PreparedSegments {
    shard: SegmentedShard,
    index: Option<VectorIndex>,
    exact: Option<ExactVectorStore>,
    live: LiveDocs,
    retained: crate::multi_res::MultiResVectors,
}

impl PreparedSegments {
    pub(super) fn open(config: &NodeConfig, paths: &SegmentPaths) -> Result<Self, Status> {
        if !paths
            .catalog
            .join("segments.json")
            .try_exists()
            .map_err(io_status)?
        {
            return Err(Status::invalid_argument(
                "segment snapshot has no catalog/segments.json",
            ));
        }
        let tail = heap_store(config).map_err(Status::failed_precondition)?;
        let shard = SegmentedShard::open_with(&paths.catalog, tail, config.vector_load())
            .map_err(|e| Status::failed_precondition(format!("snapshot catalog: {e}")))?;
        let set = shard.snapshot();
        if set.manifest().source_owner.is_some() {
            return Err(Status::failed_precondition(
                "source-managed index snapshots require a coherent source-catalog restore",
            ));
        }
        check_attached_derived(
            config,
            shard.derived(),
            shard.doc_count(),
            "snapshot catalog",
        )
        .map_err(Status::failed_precondition)?;
        let plain = load_plain(config, &paths.vector)?;
        let index = open_index(set, plain)?;
        if let Some(index) = index.as_ref() {
            config
                .check_vector_backend(&index.descriptor().backend_kind, "the snapshot")
                .map_err(Status::failed_precondition)?;
        }
        let exact = open_exact(set, index.as_ref(), &paths.exact)?;
        let mut live = if paths.live.try_exists().map_err(io_status)? {
            LiveDocs::open(&paths.live).map_err(io_status)?
        } else {
            LiveDocs::default()
        };
        let rows = shard
            .doc_count()
            .max(index.as_ref().map_or(0, |image| image.len() as u64));
        if live.persisted_rows() > rows {
            return Err(Status::invalid_argument(
                "snapshot live-row overlay exceeds its artifacts",
            ));
        }
        set.merge_tombstones(&mut live)
            .map_err(Status::invalid_argument)?;
        let retained = open_retained(config, paths, set, &live, rows)?;
        Ok(Self {
            shard,
            index,
            exact,
            live,
            retained,
        })
    }

    /// Refuse a manifest whose row counts, dimension or scoring identity
    /// disagree with the staged catalog it describes.
    pub(super) fn check_claims(&self, manifest: &RepositoryManifest) -> Result<(), Status> {
        let vectors = self.index.as_ref().map_or(0, |index| index.len() as u64);
        let documents = u64::from(self.shard.next_doc_id());
        let physical = vectors.max(documents);
        let live = physical - self.live.deleted_count().min(physical);
        let dim = self
            .index
            .as_ref()
            .and_then(VectorIndex::dim_opt)
            .unwrap_or(0) as u32;
        let fingerprint = self
            .index
            .as_ref()
            .map(|index| index.descriptor().scoring_fingerprint)
            .unwrap_or_default();
        let claimed = (
            manifest.vector_rows,
            manifest.document_rows,
            manifest.live_rows,
            manifest.dim,
            manifest.scoring_fingerprint.as_str(),
        );
        if claimed != (vectors, documents, live, dim, fingerprint.as_str()) {
            return Err(Status::failed_precondition(format!(
                "the repository manifest claims {claimed:?} as (vector rows, document rows, live \
                 rows, dim, scoring fingerprint) but its catalog holds {:?}",
                (vectors, documents, live, dim, fingerprint)
            )));
        }
        Ok(())
    }

    /// The image's vectors must come from the embedding this shard states:
    /// an image that records another, or holds vectors with no record, is
    /// refused before anything is swapped.
    pub(super) fn check_embedding(&self, guard: &ShardState) -> Result<(), Status> {
        let set = self.shard.snapshot();
        let stated = self.stated_after_install(guard)?;
        let describe = |e: Option<&crate::pb::VectorEmbedding>| {
            e.map_or_else(
                || "no embedding".to_string(),
                crate::mapped_vector::describe,
            )
        };
        match (set.embedding(), stated) {
            (Some(held), Some(stated)) if held == stated => Ok(()),
            (Some(held), stated) => Err(Status::failed_precondition(format!(
                "the snapshot holds vectors of {}, but this shard states {}; a snapshot installs \
                 only on a shard of the same embedding",
                crate::mapped_vector::describe(&held),
                describe(stated.as_ref())
            ))),
            (None, stated) if set.holds_vectors() => Err(Status::failed_precondition(format!(
                "the snapshot holds vectors but records no embedding, so which model made them \
                 cannot be shown (this shard states {}); export it again from a rebuilt shard",
                describe(stated.as_ref())
            ))),
            (None, _) => Ok(()),
        }
    }

    /// The embedding the shard states once the image is in: the image's own
    /// field binding replaces the shard's ([`Self::activate`] takes it over),
    /// and must name the field and state the embedding the node's settings
    /// do; without one, the node's settings.
    fn stated_after_install(
        &self,
        guard: &ShardState,
    ) -> Result<Option<crate::pb::VectorEmbedding>, Status> {
        let Some(stored) = self.shard.binding() else {
            return Ok(guard.vector_embedding.clone());
        };
        let incoming =
            crate::mapped_vector::decode(&stored.vector_binding, &stored.plan_fingerprint)
                .map_err(|error| {
                    Status::failed_precondition(format!(
                        "the snapshot's vector binding is invalid: {}",
                        error.message()
                    ))
                })?;
        match incoming {
            Some(binding) => {
                guard.check_bound_vector(&binding)?;
                Ok(binding.embedding)
            }
            None => Ok(guard.vector_embedding.clone()),
        }
    }

    pub(super) fn check_provider(&self, guard: &ShardState) -> Result<(), Status> {
        let Some(incoming) = self.index.as_ref().map(VectorIndex::descriptor) else {
            return Ok(());
        };
        let serving_kind = guard
            .index
            .as_ref()
            .map(|i| i.descriptor().backend_kind)
            .or_else(|| {
                guard
                    .wal
                    .as_ref()
                    .map(|w| w.manifest().vector_backend.clone())
                    .filter(|kind| !kind.is_empty())
            });
        if serving_kind.is_some_and(|kind| kind != incoming.backend_kind) {
            return Err(Status::failed_precondition(
                "snapshot vector provider differs from this shard",
            ));
        }
        if let Some(serving) = guard.index.as_ref().map(VectorIndex::descriptor) {
            if serving.scoring_fingerprint != incoming.scoring_fingerprint {
                return Err(Status::failed_precondition(format!(
                    "snapshot image scores under {}/{} but this shard serves {}/{}; a snapshot installs only from the same provider state",
                    incoming.backend_kind, incoming.scoring_fingerprint,
                    serving.backend_kind, serving.scoring_fingerprint,
                )));
            }
        }
        Ok(())
    }

    /// The vectors and the documents.
    fn counts(&self) -> (u64, u64) {
        (
            self.index.as_ref().map_or(0, |index| index.len() as u64),
            self.shard.doc_count(),
        )
    }

    /// Start the log of a shard that gets this image, in `logs` and as the
    /// generation after `previous`, whose records describe other contents. It
    /// names the same first log.
    pub(super) fn start_log(
        &self,
        previous: &wal::WalManifest,
        config: &NodeConfig,
        logs: &Path,
    ) -> std::io::Result<WalWriter> {
        let counts = self.counts();
        // What a reopen counts as sealed: the catalog's rows, or the
        // vector image's when it holds more.
        let sealed_rows = u64::from(self.shard.tail_base()).max(counts.0);
        // The installed image is state this fresh log does NOT
        // contain: record it as preexisting so the reshard tool
        // refuses a log-only replay that would drop the image. The
        // document count is the row tip, as at a first open over a
        // populated shard: a crash before the marker below is synced
        // reopens a log that started over exactly the rows the catalog
        // seals.
        let preexisting = (counts.0, sealed_rows);
        let source_generation = previous.generation;
        let index = self.index.as_ref();
        let mut manifest = wal_manifest(index, config, source_generation + 1, preexisting);
        manifest.bucket_bits = previous.bucket_bits;
        manifest.bucket_count = previous.bucket_count;
        manifest.first_log_id = previous.first_log_id.clone();
        let mut log = WalWriter::create(logs, manifest)?;
        log.append(wal_record::Op::Snapshot(SnapshotMarker {
            source_generation,
        }))?;
        let rows = counts.0.max(u64::from(self.shard.next_doc_id()));
        if let Some(bind) = ShardState::bind_record_over(self.shard.binding(), rows) {
            log.append(bind)?;
        }
        // The installed image seals its rows already: the new log's last
        // record here is its durable point.
        log.append(wal_record::Op::Flush(FlushMarker { sealed_rows }))?;
        log.flush()?;
        log.flush_marker_in_force(sealed_rows);
        Ok(log)
    }

    pub(super) fn activate(self, guard: &mut ShardState) -> (u64, u64) {
        let counts = self.counts();
        guard.mapped_binding = self.shard.binding().cloned();
        guard.bm25 = Some(Bm25Shard::Segmented(self.shard));
        guard.index = self.index;
        guard.exact_vectors = self.exact;
        guard.multi_res_vectors = self.retained;
        guard.live_docs = self.live;
        guard.parents = Default::default();
        guard.unsealed = Default::default();
        guard.advance_stats_epoch();
        counts
    }
}

fn io_status(error: std::io::Error) -> Status {
    Status::invalid_argument(format!("snapshot artifact: {error}"))
}

fn load_plain(config: &NodeConfig, path: &Path) -> Result<Option<VectorIndex>, Status> {
    if !path.try_exists().map_err(io_status)? {
        return Ok(None);
    }
    let mut image = VectorIndex::load(&config.vector_backend, path)
        .map_err(|e| Status::invalid_argument(format!("snapshot vector image: {e}")))?;
    image
        .prepare()
        .map_err(|e| Status::invalid_argument(format!("snapshot image: {e}")))?;
    Ok(Some(image))
}

fn open_index(
    set: &Arc<OpenedSegmentSet>,
    plain: Option<VectorIndex>,
) -> Result<Option<VectorIndex>, Status> {
    let Some(first) = (0..set.len()).find_map(|i| set.vector(i)) else {
        return plain.map(|image| adopt_tail(set, image)).transpose();
    };
    let backend = first
        .backend_config()
        .map_err(|e| Status::invalid_argument(format!("segment backend: {e}")))?;
    let dim = first
        .dim_opt()
        .ok_or_else(|| Status::invalid_argument("segment vector image has no dimension"))?;
    let tail = VectorIndex::from_backend_config(dim, &backend)
        .map_err(|e| Status::invalid_argument(format!("segment tail image: {e}")))?;
    let provider = SegmentedProvider::open(set.clone(), tail)
        .map_err(|e| Status::invalid_argument(format!("segment vectors: {e}")))?;
    Ok(Some(VectorIndex::from_provider(provider)))
}

/// The index of a catalog that has no vector yet, over the empty image that
/// keeps their dimension and calibration. The next open refuses an image
/// with rows, so an install must not take one either.
fn adopt_tail(set: &Arc<OpenedSegmentSet>, image: VectorIndex) -> Result<VectorIndex, Status> {
    if !image.is_empty() {
        return Err(Status::invalid_argument(format!(
            "the snapshot vector image holds {} rows outside the segment catalog",
            image.len()
        )));
    }
    SegmentedProvider::open(set.clone(), image)
        .map(VectorIndex::from_provider)
        .map_err(|e| Status::invalid_argument(format!("segment tail image: {e}")))
}

fn open_exact(
    set: &OpenedSegmentSet,
    index: Option<&VectorIndex>,
    path: &Path,
) -> Result<Option<ExactVectorStore>, Status> {
    let exact = if path.try_exists().map_err(io_status)? {
        let exact = ExactVectorStore::open(path).map_err(io_status)?;
        if exact.len() != index.map_or(0, VectorIndex::len)
            || exact.dim() != index.and_then(VectorIndex::dim_opt)
        {
            return Err(Status::invalid_argument(
                "snapshot exact-vector sidecar shape disagrees with provider images",
            ));
        }
        exact.verify_payload().map_err(io_status)?;
        Some(exact)
    } else {
        None
    };
    match index.and_then(VectorIndex::as_segmented) {
        Some(provider) => {
            let dim = provider
                .tail()
                .dim_opt()
                .ok_or_else(|| Status::invalid_argument("segment provider has no dimension"))?;
            ExactVectorStore::from_segments(set, dim)
                .map(Some)
                .map_err(|e| Status::invalid_argument(format!("snapshot exact-vector view: {e}")))
        }
        None => Ok(exact),
    }
}

fn open_retained(
    config: &NodeConfig,
    paths: &SegmentPaths,
    set: &OpenedSegmentSet,
    live: &LiveDocs,
    rows: u64,
) -> Result<crate::multi_res::MultiResVectors, Status> {
    let sealed = (0..set.len()).any(|i| set.vector(i).is_some());
    let retained = if sealed {
        set.retained_vectors().map_err(Status::invalid_argument)?
    } else {
        crate::multi_res_storage::open_generation(&paths.retained, rows, live)
            .map_err(|e| Status::invalid_argument(format!("snapshot retained vectors: {e}")))?
    };
    let rows_with_vectors = set
        .manifest()
        .segments
        .iter()
        .filter(|meta| !meta.vector.file.is_empty())
        .flat_map(|meta| meta.base_label as usize..(meta.base_label + meta.rows) as usize);
    crate::multi_res_wal::require_coverage(
        &retained,
        rows_with_vectors,
        live,
        &config.matryoshka_prefix_dims,
        config.matryoshka_active_dim,
    )
    .map_err(Status::failed_precondition)?;
    Ok(retained)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vector::EMBEDDED_TURBOVEC;

    /// A shard that took such an image would not open again.
    #[test]
    fn an_image_with_rows_outside_the_catalog_is_not_installed() {
        const DIM: usize = 8;
        let missing = std::env::temp_dir().join(format!("no-catalog-{}", std::process::id()));
        let set = Arc::new(OpenedSegmentSet::open(missing).unwrap());
        let rows = crate::harness::unit_vectors(8, DIM, 3);
        let backend = VectorIndex::fit_backend_config(EMBEDDED_TURBOVEC, DIM, 4, &rows).unwrap();
        let mut image = VectorIndex::from_backend_config(DIM, &backend).unwrap();
        image.add(&rows, DIM).unwrap();

        let refused = open_index(&set, Some(image)).err();
        let refused = refused.expect("the image holds rows of no segment");
        assert!(refused.message().contains("holds 8 rows"), "{refused}");
    }
}
