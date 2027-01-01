//! Inbound repository snapshot staging, validation, and segment catalog cutover.

#[cfg(feature = "net")]
use crate::node::GivenBy;
use crate::node::*;
#[cfg(feature = "net")]
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::InstallSnapshotFromRequest;

#[path = "segment_cutover.rs"]
mod segment_cutover;
#[path = "segment_prepare.rs"]
mod segment_prepare;
#[path = "swap.rs"]
mod swap;

pub(in crate::node) use swap::end_interrupted_install;

use segment_prepare::{PreparedSegments, SegmentPaths};

/// What the shard is once it has the rows of an image.
#[derive(Clone, Debug)]
pub(crate) enum Becomes {
    /// A copy of the shard that the image is from.
    #[cfg(feature = "net")]
    ACopy,
    /// The shard that it was, with the rows that an operator wants it to have from now
    /// on ([`NodeServiceImpl::first_log_with`]).
    TheSame(#[cfg(feature = "net")] GivenBy),
}

impl Becomes {
    /// What an operator wants with `request`.
    pub(in crate::node) fn with(request: &InstallSnapshotFromRequest) -> Self {
        #[cfg(not(feature = "net"))]
        let _ = request;
        Becomes::TheSame(
            #[cfg(feature = "net")]
            GivenBy {
                peer: match &request.source {
                    Some(Source::PeerAddr(peer)) => Some(peer.clone()),
                    _ => None,
                },
                accepts_loss: request.accept_record_loss,
                asked: None,
            },
        )
    }

    /// The same, once the plane was asked what the shard of `node` lacks, if that matters
    /// ([`NodeServiceImpl::ask_what_it_lacks`]).
    #[cfg(feature = "net")]
    pub(in crate::node) async fn asked_for(self, node: &NodeServiceImpl) -> Result<Self, Status> {
        match self {
            Becomes::TheSame(given) => node.ask_what_it_lacks(given).await.map(Becomes::TheSame),
            Becomes::ACopy => Ok(self),
        }
    }

    /// [`Self::TheSame`] with an image of which nobody says more.
    fn the_same() -> Self {
        Becomes::TheSame(
            #[cfg(feature = "net")]
            GivenBy::default(),
        )
    }

    /// The first log that the shard names from now on (`WalManifest::first_log_id`).
    fn first_log_id(
        &self,
        node: &NodeServiceImpl,
        guard: &ShardState,
        image: &RepositoryManifest,
    ) -> Result<String, Status> {
        match self {
            #[cfg(feature = "net")]
            Becomes::ACopy => Ok(image.wal_first_log_id.clone()),
            #[cfg(feature = "net")]
            Becomes::TheSame(given) => node.first_log_with(guard, image, given),
            #[cfg(not(feature = "net"))]
            Becomes::TheSame() => node.first_log_with(guard, image),
        }
    }
}

fn check_pending_compaction(guard: &ShardState) -> Result<(), Status> {
    if guard.pending_compaction.is_some() {
        return Err(Status::failed_precondition(
            "a compaction cutover is pending its closing flush on this shard; call Flush \
             before installing a snapshot",
        ));
    }
    Ok(())
}

impl NodeServiceImpl {
    /// Stage a repository directory into the staging generation dir:
    /// the manifest and every artifact it names, copied as they are.
    /// Verification happens in [`Self::install_staged_repository`].
    pub(in crate::node) fn stage_from_directory(
        source: &Path,
        tmp_dir: &Path,
    ) -> Result<(RepositoryManifest, String), Status> {
        let (manifest, sha) = repo::read_manifest(source).map_err(|e| {
            Status::invalid_argument(format!("repository {}: {e}", source.display()))
        })?;
        let io_err = |what: &Path, e: std::io::Error| {
            Status::internal(format!("stage {}: {e}", what.display()))
        };
        std::fs::create_dir_all(tmp_dir).map_err(|e| io_err(tmp_dir, e))?;
        std::fs::copy(
            source.join(repo::MANIFEST_FILE),
            tmp_dir.join(repo::MANIFEST_FILE),
        )
        .map_err(|e| io_err(&source.join(repo::MANIFEST_FILE), e))?;
        for artifact in &manifest.artifacts {
            let from = source.join(&artifact.file);
            let to = tmp_dir.join(&artifact.file);
            if let Some(parent) = to.parent() {
                std::fs::create_dir_all(parent).map_err(|e| io_err(parent, e))?;
            }
            std::fs::copy(&from, &to).map_err(|e| {
                Status::invalid_argument(format!(
                    "artifact {:?} is unreadable at {}: {e}",
                    artifact.file,
                    from.display()
                ))
            })?;
        }
        Ok((manifest, sha))
    }

    /// Verify a staged repository against its manifest and install its
    /// segment catalog. Refuses, by name and before touching the live
    /// shard: what `check_staged_repository` refuses, or more rows than
    /// the shard's slot limit leaves room for.
    pub fn install_staged_repository(
        &self,
        tmp_dir: &Path,
        manifest: &RepositoryManifest,
    ) -> Result<InstallSnapshotResponse, Status> {
        self.check_staged_repository(tmp_dir, manifest)?;
        self.apply_segment_snapshot(tmp_dir, manifest, Becomes::the_same())
    }

    /// Refuse a staged repository with a size or digest mismatch, or one of
    /// another shard's slot offset or collection. One that passes is on the
    /// disk, so that an install can decide for it. This reads all of it.
    pub(in crate::node) fn check_staged_repository(
        &self,
        tmp_dir: &Path,
        manifest: &RepositoryManifest,
    ) -> Result<(), Status> {
        self.check_takes_writes(&read_shard(&self.state))?;
        repo::verify_artifacts(tmp_dir, manifest).map_err(Status::invalid_argument)?;
        if manifest.slot_offset != self.config.slot_offset {
            return Err(Status::failed_precondition(format!(
                "snapshot was exported from a shard at slot offset {}, this shard serves {}; \
                 a repository image installs only on the shard it describes",
                manifest.slot_offset, self.config.slot_offset
            )));
        }
        if manifest.collection != self.config.collection {
            return Err(Status::failed_precondition(format!(
                "snapshot belongs to collection {:?}, this shard serves {:?}",
                manifest.collection, self.config.collection
            )));
        }
        swap::sync_image(tmp_dir, manifest)
            .map_err(|e| Status::internal(format!("sync staging {}: {e}", tmp_dir.display())))
    }

    /// Validate the incoming generation before taking the catalog publication fence.
    pub(in crate::node) fn apply_segment_snapshot(
        &self,
        tmp_dir: &Path,
        manifest: &RepositoryManifest,
        becomes: Becomes,
    ) -> Result<InstallSnapshotResponse, Status> {
        self.apply_image_of(tmp_dir, manifest, becomes, Brings::Image(None))
    }

    /// [`Self::apply_segment_snapshot`] of an image that `brings`: the fence
    /// decides on it under the shard's lock, right before the swap.
    pub(in crate::node) fn apply_image_of(
        &self,
        tmp_dir: &Path,
        manifest: &RepositoryManifest,
        becomes: Becomes,
        brings: Brings,
    ) -> Result<InstallSnapshotResponse, Status> {
        let _seal = self.seal_lock.lock().expect("seal lock poisoned");
        {
            let guard = read_shard(&self.state);
            guard.check_index_owned_write()?;
        }
        let path = self
            .config
            .index_path
            .as_ref()
            .expect("handler requires index_path");
        let staged = SegmentPaths::staged(tmp_dir);
        let prepared = PreparedSegments::open(&self.config, &staged)?;
        prepared.check_claims(manifest)?;
        // The claims match the catalog, so its rows are the image's: an
        // image holding ids past this shard's slot limit is not installed.
        self.config
            .check_slot_limit(manifest.vector_rows.max(manifest.document_rows))
            .map_err(|error| {
                Status::failed_precondition(format!("the snapshot does not fit: {error}"))
            })?;
        let mut guard = self.write_unfenced(brings)?;
        guard.check_index_owned_write()?;
        check_pending_compaction(&guard)?;
        self.check_no_stranded_marker(&guard)?;
        prepared.check_provider(&guard)?;
        let first_log_id = becomes.first_log_id(self, &guard, manifest)?;
        prepared.check_embedding(&guard)?;
        let root = segments_root(path);
        let (num_vectors, num_documents) =
            crate::segments::SegmentCatalog::with_generation_lock(&root, || {
                let image = segment_cutover::Image {
                    prepared,
                    first_log_id,
                    took_in: segment_cutover::took_in(manifest),
                    staged: tmp_dir,
                };
                segment_cutover::install(self, &mut guard, image, path)
            })
            .map_err(Status::failed_precondition)??;
        Ok(InstallSnapshotResponse {
            path: root.display().to_string(),
            num_vectors,
            num_documents,
            manifest: Some(manifest.to_pb()),
        })
    }
}
