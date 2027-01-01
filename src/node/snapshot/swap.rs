//! The files of a shard change from one image to another as a whole, also when
//! the node stops in the middle of it.
//!
//! An image is made ready beside the shard, with the log that starts with it.
//! One rename of its directory decides for it. The moves that follow come to
//! their end in any case: those that a stop left are made by the next open,
//! before it reads anything of the shard.

use std::io;

use super::segment_prepare::SegmentPaths;
use crate::node::*;
use crate::postings::fsync_parent;
#[cfg(test)]
use crate::segments::write_steps::{self, Step as Reached};

/// The directory of an image that is decided (`<index path>.snap-install/`).
fn decided_dir(index_path: &Path) -> PathBuf {
    let mut path = index_path.as_os_str().to_owned();
    path.push(".snap-install");
    PathBuf::from(path)
}

/// Where the log of an image waits: `gen-<n>` in here is the generation after
/// the last one of the shard.
pub(super) fn staged_log(image: &Path) -> PathBuf {
    wal::wal_dir(&image.join("shard"))
}

/// Make an image durable in its directory, with the manifest that tells an
/// interrupted install what belongs to it.
pub(super) fn sync_image(directory: &Path, manifest: &RepositoryManifest) -> io::Result<()> {
    for artifact in &manifest.artifacts {
        std::fs::File::open(directory.join(&artifact.file))?.sync_all()?;
    }
    repo::write_manifest(directory, manifest).map_err(io::Error::other)?;
    sync_directories(directory)?;
    fsync_parent(directory)
}

/// Make durable which files are in `directory`.
fn sync_entries(directory: &Path) -> io::Result<()> {
    fsync_parent(&directory.join("any"))
}

/// [`sync_entries`] of `directory` and of each directory in it.
pub(super) fn sync_directories(directory: &Path) -> io::Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if path.is_dir() {
            sync_directories(&path)?;
        }
    }
    sync_entries(directory)
}

/// One move of a file or directory.
enum Step {
    Remove(PathBuf),
    Rename(PathBuf, PathBuf),
}

impl Step {
    fn take(&self) -> io::Result<()> {
        match self {
            Step::Remove(path) if path.is_dir() => std::fs::remove_dir_all(path),
            Step::Remove(path) => std::fs::remove_file(path),
            Step::Rename(from, to) => std::fs::rename(from, to),
        }
    }
}

/// An image that the shard at `index_path` has from now on.
pub(super) struct DecidedImage {
    directory: PathBuf,
    index_path: PathBuf,
}

impl DecidedImage {
    /// Decide for the image in `staged` ([`sync_image`]). When this fails, the
    /// shard has the old one.
    pub(super) fn decide(staged: &Path, index_path: &Path) -> io::Result<Self> {
        let directory = decided_dir(index_path);
        #[cfg(test)]
        write_steps::reached(Reached::ImageStaged);
        std::fs::rename(staged, &directory)?;
        #[cfg(test)]
        write_steps::reached(Reached::ImageMoved);
        Ok(Self {
            directory,
            index_path: index_path.to_path_buf(),
        })
    }

    /// The image whose moves a stop has interrupted, if there is one.
    fn interrupted(index_path: &Path) -> io::Result<Option<Self>> {
        let directory = decided_dir(index_path);
        Ok(directory.try_exists()?.then(|| Self {
            directory,
            index_path: index_path.to_path_buf(),
        }))
    }

    /// The moves that are left, in their order. A file that the image does not
    /// have goes, and one that is neither in the image's directory nor missing
    /// from its manifest is in its place already. The old catalog that a stop
    /// can leave goes with [`recover_segments_swap`].
    fn steps(&self) -> io::Result<Vec<Step>> {
        let from = SegmentPaths::staged(&self.directory);
        let to = SegmentPaths::installed(&self.index_path);
        let old = segments_old_dir(&self.index_path);
        let mut steps = Vec::new();
        if from.catalog.try_exists()? {
            if old.try_exists()? {
                steps.push(Step::Remove(old.clone()));
            }
            let is_replaced = to.catalog.try_exists()?;
            if is_replaced {
                steps.push(Step::Rename(to.catalog.clone(), old.clone()));
            }
            steps.push(Step::Rename(from.catalog.clone(), to.catalog.clone()));
            if is_replaced {
                steps.push(Step::Remove(old));
            }
        }
        let (manifest, _) = repo::read_manifest(&self.directory).map_err(io::Error::other)?;
        for (staged, place) in from.beside_catalog().into_iter().zip(to.beside_catalog()) {
            let name = staged.strip_prefix(&self.directory).unwrap_or(&staged);
            let is_in_image = |one: &repo::Artifact| Path::new(&one.file) == name;
            if staged.try_exists()? {
                steps.push(Step::Rename(staged, place));
            } else if !manifest.artifacts.iter().any(is_in_image) && place.try_exists()? {
                steps.push(Step::Remove(place));
            }
        }
        let log = staged_log(&self.directory);
        if let Some((_, generation)) = wal::latest_gen(&log)? {
            let logs = wal::wal_dir(&self.index_path);
            let place = logs.join(generation.file_name().unwrap_or_default());
            steps.push(Step::Rename(generation, place));
        }
        Ok(steps)
    }

    /// Move everything into its place, once the decision is on the disk.
    pub(super) fn put_in_place(&self) -> io::Result<()> {
        fsync_parent(&self.directory)?;
        for step in self.steps()? {
            step.take()?;
            #[cfg(test)]
            write_steps::reached(Reached::ImageMoved);
        }
        Ok(())
    }

    /// The moves are done, and nothing is left to do after a stop.
    pub(super) fn end(self) -> io::Result<()> {
        let logs = wal::wal_dir(&self.index_path);
        if logs.try_exists()? {
            sync_entries(&logs)?;
            if let Some((generation, _)) = wal::latest_gen(&logs)? {
                wal::remember(&logs, generation);
            }
        }
        fsync_parent(&self.index_path)?;
        // One rename again: a directory that a stop leaves half removed would
        // look like an image without most of its files.
        let done = generation_tmp_dir(&self.index_path);
        if done.try_exists()? {
            std::fs::remove_dir_all(&done)?;
        }
        std::fs::rename(&self.directory, &done)?;
        #[cfg(test)]
        write_steps::reached(Reached::ImageMoved);
        fsync_parent(&self.index_path)?;
        if let Err(error) = std::fs::remove_dir_all(&done) {
            eprintln!("snapshot installed; remove {}: {error}", done.display());
        }
        Ok(())
    }
}

/// End the install that the node stopped in, if there is one.
pub(in crate::node) fn end_interrupted_install(index_path: &Path) -> io::Result<()> {
    let Some(image) = DecidedImage::interrupted(index_path)? else {
        return Ok(());
    };
    eprintln!(
        "the node stopped while it installed the image in {}; putting it in place now",
        image.directory.display()
    );
    image.put_in_place()?;
    image.end()
}
