//! The files of a log written anew after a sync has failed.
//!
//! The kernel may have dropped pages that it could not write, and says so only once. What
//! a file gives back is still checked record by record, so it can serve to write a new
//! one, though it may come from memory. The new files and their folder are synced before
//! the log takes another record.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::bucket::{BucketWriter, Syncs};
use super::frames::scan_records;
use super::layout::{bucket_path, markers_path};
use super::sources;
use super::trouble::Trouble;
use super::writer::WalWriter;

#[cfg(test)]
use super::faults::{self, Step};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Which {
    Sources,
    Markers,
    Bucket(u32),
}

/// One file, with the length and the number of records that its writer has given it.
struct Part {
    which: Which,
    path: PathBuf,
    length: u64,
    /// `None` where only the length is known. That many whole records are all of them.
    records: Option<u64>,
}

/// What has to be written anew. The log takes no record until it is
/// [adopted](WalWriter::go_on), so the files stay as they are without the shard's lock.
pub(crate) struct Anew {
    dir: PathBuf,
    generation: u64,
    log_id: String,
    parts: Vec<Part>,
    trouble: Arc<Trouble>,
}

/// The new files, in the places of the old ones.
pub(crate) struct WrittenAnew {
    generation: u64,
    log_id: String,
    files: Vec<(Which, File)>,
}

impl Anew {
    /// Write and sync the files. An error that says `InvalidData` means that records are
    /// gone; after any other one it can be tried again.
    pub(crate) fn write(self) -> io::Result<WrittenAnew> {
        let mut files = Vec::with_capacity(self.parts.len());
        for part in &self.parts {
            let file = part.replace().inspect_err(|error| {
                if error.kind() == io::ErrorKind::InvalidData {
                    self.trouble.is_lost(&self.dir, error);
                }
            })?;
            files.push((part.which, file));
        }
        File::open(&self.dir)?.sync_all()?;
        Ok(WrittenAnew {
            generation: self.generation,
            log_id: self.log_id,
            files,
        })
    }
}

/// Cut the file of a bucket or of the markers back to its first `records`, which end at
/// `length`.
pub(super) fn cut_log(path: &Path, length: u64, records: u64) -> io::Result<()> {
    let which = Which::Bucket(0);
    let records = Some(records);
    cut(Part {
        which,
        path: path.to_path_buf(),
        length,
        records,
    })
}

/// Cut the file of sources back to `length`, where one of its blobs ends.
pub(super) fn cut_sources(path: &Path, length: u64) -> io::Result<()> {
    cut(Part {
        which: Which::Sources,
        path: path.to_path_buf(),
        length,
        records: None,
    })
}

/// Cut a file back to `part` and sync it. Its sync can fail because of an earlier write, also
/// one of a process that is gone. The file is written anew then.
fn cut(part: Part) -> io::Result<()> {
    let Err(error) = part.shorten() else {
        return Ok(());
    };
    let path = part.path.display();
    eprintln!("wal: {path} can't be cut back to its last flush ({error}) and is written anew");
    let replaced = part.replace().and_then(|_| {
        let dir = part
            .path
            .parent()
            .expect("a file of the log is in its folder");
        File::open(dir)?.sync_all()
    });
    replaced.map_err(|again| {
        let what = format!(
            "{path} can't be cut back to its last flush ({error}), nor written anew: {again}"
        );
        io::Error::new(again.kind(), what)
    })
}

impl Part {
    fn shorten(&self) -> io::Result<()> {
        let file = OpenOptions::new().write(true).open(&self.path)?;
        #[cfg(test)]
        faults::before(Step::Cut, &file)?;
        file.set_len(self.length)?;
        #[cfg(test)]
        faults::before(Step::Sync, &file)?;
        file.sync_all()
    }

    /// Write and sync a new file and move it to the place of the old one.
    fn replace(&self) -> io::Result<File> {
        let next = self.path.with_extension("wal.anew");
        let file = self.write(&next).inspect_err(|_| {
            let _ = std::fs::remove_file(&next);
        })?;
        std::fs::rename(&next, &self.path)?;
        Ok(file)
    }

    fn write(&self, next: &Path) -> io::Result<File> {
        let mut to = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(next)?;
        let mut from = File::open(&self.path)?.take(self.length);
        let copied = io::copy(&mut from, &mut to)?;
        to.flush()?;
        let gone = |what: String| {
            let what = format!("{}: {what}", self.path.display());
            io::Error::new(io::ErrorKind::InvalidData, what)
        };
        if copied != self.length {
            return Err(gone(format!("{copied} of {} bytes are there", self.length)));
        }
        let (records, length) = match self.which {
            Which::Sources if self.length == 0 => (0, 0),
            Which::Sources => sources::count(next)?,
            _ => scan_records(next).map(|scan| (scan.last_seq, scan.valid_len))?,
        };
        let expected = self.records.unwrap_or(records);
        if (records, length) != (expected, self.length) {
            return Err(gone(format!(
                "{records} records with {length} of {} bytes are whole",
                self.length
            )));
        }
        #[cfg(test)]
        faults::before(Step::Sync, &to)?;
        to.sync_all()?;
        Ok(to)
    }
}

impl WalWriter {
    /// The files whose sync has failed. `None` while all can be trusted.
    pub(crate) fn begin_anew(&mut self) -> io::Result<Option<Anew>> {
        if !self.trouble.has_distrusted() {
            return Ok(None);
        }
        self.catch_up()?;
        let mut parts = Vec::new();
        if let Some(sources) = self.sources.as_ref().filter(|it| it.syncs().have_failed()) {
            let (length, records) = sources.holds();
            let path = sources::path(&self.dir);
            parts.push((Which::Sources, path, length, records));
        }
        let markers = (Which::Markers, markers_path(&self.dir), &self.markers);
        let buckets = (self.buckets.iter())
            .map(|(id, file)| (Which::Bucket(*id), bucket_path(&self.dir, *id), file));
        for (which, path, file) in std::iter::once(markers).chain(buckets) {
            if file.syncs().have_failed() {
                let (length, records) = file.holds()?;
                parts.push((which, path, length, records));
            }
        }
        let parts = parts.into_iter();
        Ok(Some(Anew {
            dir: self.dir.clone(),
            generation: self.manifest.generation,
            log_id: self.manifest.log_id.clone(),
            parts: parts
                .map(|(which, path, length, records)| Part {
                    which,
                    path,
                    length,
                    records: Some(records),
                })
                .collect(),
            trouble: Arc::clone(&self.trouble),
        }))
    }

    /// Whether a file can't be trusted, one that failed while others were written anew
    /// among them.
    fn have_failed_syncs(&self) -> bool {
        let sources = self.sources.as_ref().map(|it| it.syncs());
        let files = std::iter::once(&self.markers).chain(self.buckets.values());
        (sources.into_iter())
            .chain(files.map(BucketWriter::syncs))
            .any(Syncs::have_failed)
    }

    /// The disk takes files again: take records, in the files written `anew` where there
    /// had to be some.
    pub(crate) fn go_on(&mut self, anew: Option<WrittenAnew>) -> io::Result<()> {
        let anew = match anew {
            Some(anew) => anew,
            None => {
                self.trouble.is_over(&self.dir);
                return Ok(());
            }
        };
        let own = (self.manifest.generation, self.manifest.log_id.as_str());
        if own != (anew.generation, anew.log_id.as_str()) {
            return Ok(());
        }
        for (which, file) in anew.files {
            match which {
                Which::Sources => {
                    if let Some(sources) = self.sources.as_mut() {
                        sources.go_on_in(file)?;
                    }
                }
                Which::Markers => self.markers.go_on_in(file)?,
                Which::Bucket(id) => {
                    if let Some(bucket) = self.buckets.get_mut(&id) {
                        bucket.go_on_in(file)?;
                    }
                }
            }
        }
        // In this order: a sync that fails from here on says so after this.
        self.trouble.trust();
        if self.have_failed_syncs() {
            self.trouble.distrust();
        }
        self.trouble.is_over(&self.dir);
        Ok(())
    }
}
