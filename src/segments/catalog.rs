//! Catalog snapshots, durable evidence and row-appending publication.

use super::*;

impl SegmentCatalog {
    pub(super) fn check_source_owner(
        &self,
        owner: Option<&crate::pb::storage::SourceIndexOwner>,
    ) -> Result<(), String> {
        self.check_disk_identity()?;
        let proposed = owner.map(SegmentSourceOwner::encode).transpose()?;
        let current = self.snapshot();
        let disk = Self::read_manifest(&self.root)?;
        for held in [
            current.manifest().source_owner.as_ref(),
            disk.as_ref().and_then(|m| m.source_owner.as_ref()),
        ]
        .into_iter()
        .flatten()
        {
            if Some(held) != proposed.as_ref() {
                return Err(
                    "source-managed index requires its owning source publication journal".into(),
                );
            }
        }
        Ok(())
    }

    pub(crate) fn publication_is_uncertain(&self) -> bool {
        self.pending_publication
            .lock()
            .map(|pending| pending.is_some())
            .unwrap_or(true)
    }

    pub fn snapshot(&self) -> Arc<OpenedSegmentSet> {
        Arc::clone(&self.current.read().expect("segment catalog lock poisoned"))
    }

    /// Storage evidence only: the owner still has to activate a matching serving
    /// view. Keep publication fenced while the caller records its durable
    /// decision. A failed manifest sync requires reopening before recovery.
    pub(crate) fn with_durable_snapshot<T>(
        &self,
        record: impl FnOnce(&OpenedSegmentSet) -> Result<T, tonic::Status>,
    ) -> Result<T, tonic::Status> {
        let failure = |e: String| tonic::Status::failed_precondition(e);
        let _update = self
            .update
            .lock()
            .map_err(|_| failure("segment update lock poisoned".into()))?;
        let pending = self
            .pending_publication
            .lock()
            .map_err(|_| failure("segment publication lock poisoned".into()))?;
        if pending.is_some() {
            return Err(failure(
                "segment publication is uncertain; reopen before recording a durable decision"
                    .into(),
            ));
        }
        let current = self
            .current
            .read()
            .map_err(|_| failure("segment catalog lock poisoned".into()))?;
        let disk = Self::read_manifest(&self.root).map_err(failure)?;
        if disk.as_ref().unwrap_or(&SegmentSetManifest::default()) != current.manifest() {
            return Err(failure(
                "durable manifest differs from the held catalog; reopen for recovery".into(),
            ));
        }
        if disk.is_some() {
            std::fs::File::open(Self::manifest_path(&self.root))
                .and_then(|file| file.sync_all())
                .map_err(|e| tonic::Status::internal(format!("sync projection manifest: {e}")))?;
        }
        std::fs::File::open(&self.root)
            .and_then(|dir| dir.sync_all())
            .map_err(|e| tonic::Status::internal(format!("sync projection directory: {e}")))?;
        // A fresh catalog creates this directory beneath the application's
        // existing container. Persist that link as well as the entries inside.
        let parent = self
            .root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(|e| tonic::Status::internal(format!("sync projection container: {e}")))?;
        record(&current)
    }

    /// The catalog root's set manifest, `None` only for a catalog that never
    /// had a segment. A manifest that is missing beside one was lost, since
    /// the first write puts it there first. That is an error like any other
    /// in reading it: a caller that took it for none would treat a catalog
    /// with published segments as one that has published nothing.
    pub fn read_manifest(root: &Path) -> Result<Option<SegmentSetManifest>, String> {
        match Self::manifest_on_disk(root)? {
            None => missing_manifest(root),
            manifest => Ok(manifest),
        }
    }

    /// The set manifest file, `None` only when nothing is at its path. For a
    /// recovery that knows from elsewhere why it can be missing beside
    /// segments. Everyone else calls [`Self::read_manifest`].
    pub(crate) fn manifest_on_disk(root: &Path) -> Result<Option<SegmentSetManifest>, String> {
        let path = root.join(SET_FILE);
        let failed = |at: &Path, error: &dyn std::fmt::Display| {
            format!("{}: read segment set: {error}", at.display())
        };
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            // A link to a missing target, as the manifest or as the root, is
            // there all the same: only nothing at the path reads as none.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                for at in [path.as_path(), root] {
                    if dangling_link(at).map_err(|error| failed(at, &error))? {
                        return Err(failed(at, &"a link to a missing target"));
                    }
                }
                return Ok(None);
            }
            Err(error) => return Err(failed(&path, &error)),
        };
        Self::parse_manifest(&bytes)
            .map(Some)
            .map_err(|error| format!("{}: {error}", path.display()))
    }

    /// Parse a set manifest's bytes, refusing another format by its number
    /// before the manifest itself is read.
    pub fn parse_manifest(bytes: &[u8]) -> Result<SegmentSetManifest, String> {
        probe_set_format(bytes)?;
        serde_json::from_slice(bytes).map_err(|error| format!("parse segment set: {error}"))
    }

    /// The set manifest file inside a catalog root.
    pub fn manifest_path(root: &Path) -> PathBuf {
        root.join(SET_FILE)
    }

    /// The directory of segment `id` under a catalog root.
    pub fn segment_dir(root: &Path, id: &str) -> PathBuf {
        root.join("segments").join(id)
    }

    /// Record the integer column the catalog's sealed segments are cut
    /// by: the same atomic manifest publication a compaction uses, so a
    /// node opening the catalog reports the partition key a partitioned
    /// compaction would have left. `None` returns the catalog to the
    /// bucket layout's declaration.
    pub fn publish_partition_key(&self, key: Option<String>) -> Result<(), String> {
        let _guard = self
            .update
            .lock()
            .map_err(|_| "segment update lock poisoned".to_string())?;
        let current = self.snapshot();
        let mut manifest = current
            .published_manifest()
            .with_binding(current.binding())?;
        manifest.epoch = manifest
            .epoch
            .checked_add(1)
            .ok_or("segment catalog epoch overflow")?;
        manifest.partition_key = key;
        self.publish(manifest).map(|_| ())
    }

    /// Pin metadata by the same atomic manifest publication used for rows.
    /// No independently mutable binding file can outlive or lag its generation.
    pub fn publish_binding(
        &self,
        binding: &StoredBinding,
    ) -> Result<Arc<OpenedSegmentSet>, String> {
        let _guard = self
            .update
            .lock()
            .map_err(|_| "segment update lock poisoned".to_string())?;
        self.check_disk_identity()?;
        let current = self.snapshot();
        match current.binding() {
            Some(held) if held != binding => {
                return Err("segment generation is bound to another mapping".into())
            }
            None if !current.is_empty() => {
                return Err("cannot bind a populated unbound segment set".into())
            }
            _ => {}
        }
        if current.manifest().binding.is_some() {
            return Ok(current);
        }
        let mut manifest = current.published_manifest().with_binding(Some(binding))?;
        manifest.epoch = manifest
            .epoch
            .checked_add(1)
            .ok_or("segment catalog epoch overflow")?;
        self.publish(manifest)
    }

    pub fn append(&self, source: SegmentSource<'_>) -> Result<Arc<OpenedSegmentSet>, String> {
        self.append_recording(source, None)
    }

    /// [`Self::append`], recording in the same manifest the model of the
    /// vectors the segment adds, so no crash leaves the vectors published
    /// without it. A catalog that records another model, or holds vectors
    /// under no record, refuses the segment.
    pub fn append_recording(
        &self,
        source: SegmentSource<'_>,
        embedding: Option<&crate::pb::VectorEmbedding>,
    ) -> Result<Arc<OpenedSegmentSet>, String> {
        let embedding = embedding.filter(|_| source.vector_path.is_some());
        if self.is_shadow() {
            return self.append_to_shadow(source, embedding);
        }
        let _guard = self
            .update
            .lock()
            .map_err(|_| "segment update lock poisoned".to_string())?;
        self.check_source_owner(None)?;
        validate_segment_id(source.segment_id)?;
        if Self::segment_dir(&self.root, source.segment_id).exists() {
            let manifest = Self::read_manifest(&self.root)?.unwrap_or_default();
            let mut published = manifest.segments.iter();
            if let Some(held) = published.find(|held| held.segment_id == source.segment_id) {
                verify_retry_source(&self.root, &source, held)?;
                // Reaffirm durability even if the first attempt failed after rename.
                // Opening reuses unchanged segments and validates any newly adopted ones.
                return self.publish(manifest);
            }
        }
        let current = self.snapshot();
        let mut manifest = current.published_manifest();
        if source.vector_path.is_some() {
            super::embedding::vectors_added(&mut manifest);
        }
        if let Some(embedding) = embedding {
            super::embedding::record_embedding(&current, &mut manifest, embedding)?;
        }
        let (metadata, _claim) = stage_over_leftovers(&self.root, source)?;
        manifest.epoch = manifest
            .epoch
            .checked_add(1)
            .ok_or("segment catalog epoch overflow")?;
        manifest.segments.push(metadata.clone());
        manifest.segments.sort_by_key(|segment| segment.base_label);
        let published = self.publish(manifest);
        if published.is_err() {
            cleanup_staged(&self.root, std::slice::from_ref(&metadata));
        }
        published
    }
}

/// Whether `path` is a link whose target is missing, where a read through
/// it answers "not found" though the path holds the link.
fn dangling_link(path: &Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(entry) if entry.file_type().is_symlink() => Ok(!path.try_exists()?),
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}
