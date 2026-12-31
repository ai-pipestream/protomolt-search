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
    records: u64,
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
            let next = part.path.with_extension("wal.anew");
            let written = part.write(&next);
            let file = written.inspect_err(|error| {
                let _ = std::fs::remove_file(&next);
                if error.kind() == io::ErrorKind::InvalidData {
                    self.trouble.is_lost(&self.dir, error);
                }
            })?;
            std::fs::rename(&next, &part.path)?;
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

impl Part {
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
            Which::Sources => sources::count(next)?,
            _ => scan_records(next).map(|scan| (scan.last_seq, scan.valid_len))?,
        };
        if (records, length) != (self.records, self.length) {
            return Err(gone(format!(
                "{records} of {} records are whole",
                self.records
            )));
        }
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
                    records,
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
