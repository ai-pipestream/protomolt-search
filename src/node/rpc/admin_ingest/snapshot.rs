//! Snapshot install, export, and streaming RPCs.

use crate::node::*;

/// An image beside the shard that it is for, whole and checked.
pub(crate) struct StagedImage {
    directory: PathBuf,
    pub(crate) manifest: RepositoryManifest,
}

impl StagedImage {
    /// Remove it. The shard has what it had.
    pub(crate) async fn discard(self) {
        let _ = tokio::fs::remove_dir_all(&self.directory).await;
    }
}

impl NodeServiceImpl {
    /// A streamed provider image has no segment catalog to install; a
    /// shard installs a repository through `InstallSnapshotFrom`.
    pub(in crate::node::rpc) async fn handle_install_snapshot(
        &self,
        _request: Request<Streaming<SnapshotChunk>>,
    ) -> Result<Response<InstallSnapshotResponse>, Status> {
        Err(Status::unimplemented(
            "InstallSnapshot streams a bare provider image, which no shard serves; install a \
             segment repository with InstallSnapshotFrom (directory, url or peer_addr)",
        ))
    }

    pub(in crate::node::rpc) async fn handle_export_snapshot(
        &self,
        request: Request<ExportSnapshotRequest>,
    ) -> Result<Response<ExportSnapshotResponse>, Status> {
        crate::metrics::timed(Route::ExportSnapshot, request, |request| async move {
            let directory = PathBuf::from(request.into_inner().directory);
            let service = self.clone();
            tokio::task::spawn_blocking(move || service.export_snapshot_blocking(&directory))
                .await
                .map_err(|e| Status::internal(format!("export task failed: {e}")))?
                .map(Response::new)
        })
        .await
    }

    pub(in crate::node::rpc) async fn handle_stream_snapshot(
        &self,
        request: Request<StreamSnapshotRequest>,
    ) -> Result<Response<<Self as NodeService>::StreamSnapshotStream>, Status> {
        crate::metrics::timed_stream(Route::StreamSnapshot, request, |_request| async move {
            let path = self.config.index_path.clone().ok_or_else(|| {
                Status::failed_precondition(
                    "shard has no persistence path (index_path); a snapshot export needs one",
                )
            })?;
            let staging = export_staging_dir(&path);
            let service = self.clone();
            let dir = staging.clone();
            let exported =
                tokio::task::spawn_blocking(move || service.export_snapshot_blocking(&dir))
                    .await
                    .map_err(|e| Status::internal(format!("export task failed: {e}")))?;
            let exported = match exported {
                Ok(exported) => exported,
                Err(e) => {
                    let _ = tokio::fs::remove_dir_all(&staging).await;
                    return Err(e);
                }
            };
            let manifest = exported
                .manifest
                .ok_or_else(|| Status::internal("export produced no manifest"))?;
            let artifacts: Vec<PathBuf> = manifest
                .artifacts
                .iter()
                .map(|artifact| staging.join(&artifact.file))
                .collect();
            let (tx, rx) = mpsc::channel::<Result<SnapshotChunk, Status>>(2);
            tokio::spawn(async move {
                let first = SnapshotChunk {
                    payload: Some(snapshot_chunk::Payload::Repository(manifest)),
                };
                if tx.send(Ok(first)).await.is_ok() {
                    for artifact in artifacts {
                        if !stream_file(&tx, &artifact).await {
                            break;
                        }
                    }
                }
                let _ = tokio::fs::remove_dir_all(&staging).await;
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        })
        .await
    }

    pub(in crate::node::rpc) async fn handle_install_snapshot_from(
        &self,
        request: Request<InstallSnapshotFromRequest>,
    ) -> Result<Response<InstallSnapshotResponse>, Status> {
        crate::metrics::timed(Route::InstallSnapshotFrom, request, |request| async move {
            let request = request.into_inner();
            let becomes = Becomes::with(&request);
            let image = self.stage_image(request).await?;
            #[cfg(feature = "net")]
            let becomes = match becomes.asked_for(self).await {
                Ok(becomes) => becomes,
                Err(status) => {
                    image.discard().await;
                    return Err(status);
                }
            };
            let installed = self.install_image(image, becomes, None).await?;
            #[cfg(feature = "net")]
            self.note_rows_given_up()?;
            Ok(Response::new(installed))
        })
        .await
    }

    /// Bring the image that `request` names beside the shard, and check all of
    /// it. The shard goes on as it is meanwhile.
    pub(crate) async fn stage_image(
        &self,
        request: InstallSnapshotFromRequest,
    ) -> Result<StagedImage, Status> {
        let path = self.config.index_path.as_ref().ok_or_else(|| {
            Status::failed_precondition(
                "shard has no persistence path (index_path); a snapshot install IS persistence",
            )
        })?;
        let directory = generation_tmp_dir(path);
        let _ = tokio::fs::remove_dir_all(&directory).await;
        let staged = self.stage_into(&directory, request).await;
        if staged.is_err() {
            let _ = tokio::fs::remove_dir_all(&directory).await;
        }
        Ok(StagedImage {
            manifest: staged?,
            directory,
        })
    }

    async fn stage_into(
        &self,
        directory: &Path,
        request: InstallSnapshotFromRequest,
    ) -> Result<RepositoryManifest, Status> {
        use crate::pb::install_snapshot_from_request::Source;
        let source = request.source.ok_or_else(|| {
            Status::invalid_argument(
                "InstallSnapshotFrom needs a source: directory, url, or peer_addr",
            )
        })?;
        let (manifest, sha) = match source {
            Source::Directory(source) => {
                let staging = directory.to_path_buf();
                // The copy goes on when the call ends, and the folder is the shard's.
                let holds_the_shard = self.clone();
                tokio::task::spawn_blocking(move || {
                    let _holds_the_shard = holds_the_shard;
                    Self::stage_from_directory(Path::new(&source), &staging)
                })
                .await
                .map_err(|e| Status::internal(format!("stage task failed: {e}")))??
            }
            #[cfg(feature = "net")]
            Source::Url(url) => {
                crate::snapshot::stage_from_url(&url, &request.bearer_token, directory).await?
            }
            #[cfg(feature = "net")]
            Source::PeerAddr(peer) => crate::snapshot::stage_from_peer(&peer, directory).await?,
            #[cfg(not(feature = "net"))]
            Source::Url(_) | Source::PeerAddr(_) => {
                return Err(Status::failed_precondition(
                    "this build has no network stack (feature `net` is off); install from a \
                     directory",
                ))
            }
        };
        repo::check_expected_sha(&request.expected_manifest_sha256, &sha)
            .map_err(Status::invalid_argument)?;
        let (service, staging) = (self.clone(), directory.to_path_buf());
        tokio::task::spawn_blocking(move || {
            service.check_staged_repository(&staging, &manifest)?;
            Ok(manifest)
        })
        .await
        .map_err(|e| Status::internal(format!("check task failed: {e}")))?
    }

    /// Put `image` in the place of what the shard holds, as a whole or not at
    /// all. An error of the disk in between closes the shard for writes until
    /// the node starts again. `turn` is that of the copy's catch-up which asked
    /// for it, and an operator's restore names none ([`Brings::Image`]).
    pub(crate) async fn install_image(
        &self,
        image: StagedImage,
        becomes: Becomes,
        turn: Option<u64>,
    ) -> Result<InstallSnapshotResponse, Status> {
        let (service, brings) = (self.clone(), Brings::Image(turn));
        let (image, installed) = tokio::task::spawn_blocking(move || {
            let installed =
                service.apply_image_of(&image.directory, &image.manifest, becomes, brings);
            (image, installed)
        })
        .await
        .map_err(|e| Status::internal(format!("install task failed: {e}")))?;
        if installed.is_err() {
            image.discard().await;
        }
        installed
    }
}
