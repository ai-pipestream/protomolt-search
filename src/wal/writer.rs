//! The generation writer: creation, resume, and manifest maintenance.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::after_loss::{begin_after, HeldRows, Unknown};
use super::bucket::BucketWriter;
use super::calls::WriteCalls;
use super::fence::FenceLedger;
use super::frames::scan_records;
use super::hand_over::{forget_left, take_left, LeftNext};
use super::kept::{remove_note, reserve_note, KeptRows, Noted};
use super::layout::{
    bucket_path, gen_dir, markers_path, newest_gen, parse_bucket_name, NewestGen, FORMAT_VERSION,
};
use super::manifest::{
    check_manifest_tables, check_version, new_log_id, read_manifest, validate_derived,
    write_manifest, WalManifest,
};
use super::newest::remember;
use super::recover::cut_to_durable_point;
use super::sources;
use super::stage::Touched;
use super::trouble::Trouble;
use crate::pb::wal::LoggedWriteCall;
use crate::vector::VectorBackendConfig;

/// How long a first-open waits for a concurrent creator's manifest to
/// appear before giving up. The winning create is a directory create
/// plus one fsynced small-file rename — milliseconds on disk, still
/// well under a second on a loaded SD card — so 10 s of slack absorbs
/// a busy machine without masking a genuinely abandoned generation
/// directory (which still fails the open, just after the wait).
pub(super) const PEER_CREATE_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const PEER_CREATE_POLL: Duration = Duration::from_millis(5);

/// The geometry check `read_manifest` applies — a log that can be
/// written but never read back must not come into existence.
pub(super) fn check_geometry(manifest: &WalManifest) -> io::Result<()> {
    if !manifest.bucket_count.is_power_of_two()
        || manifest.bucket_count == 0
        || 1u64 << manifest.bucket_bits != u64::from(manifest.bucket_count)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "bad bucket geometry: bucket_bits={} bucket_count={}",
                manifest.bucket_bits, manifest.bucket_count
            ),
        ));
    }
    Ok(())
}

/// [`open_over`] for a caller that has not looked at the shard's rows.
pub fn open_or_create(
    wal_dir: &Path,
    sealed_rows: u64,
    fresh: WalManifest,
) -> io::Result<WalWriter> {
    open_over(wal_dir, sealed_rows, fresh, || Box::new(Unknown))
}

/// Open a shard's WAL the way a starting node does: resume the newest
/// generation, cut back to the last durable point of a catalog that
/// seals `sealed_rows` rows (buffered appends that outlived a crash go,
/// from every file; what an orderly stop kept stays, see `super::kept`)
/// or, when no log exists, create generation 0 from `fresh`. After a lost
/// log it begins the next one, which names what the lost one has of the
/// rows that `held` shows (see `super::after_loss`).
///
/// Concurrent first-open is idempotent: twin nodes sharing the shard
/// files can cold-start together. A peer's create is visible (the
/// generation directory) before it is complete (the manifest rename),
/// so a NotFound while reading a just-appeared generation is retried
/// until `PEER_CREATE_TIMEOUT` rather than failing the open, and the
/// create side is claimed atomically — every opener returns a valid
/// writer onto the SAME well-formed generation.
pub fn open_over<'a>(
    wal_dir: &Path,
    sealed_rows: u64,
    fresh: WalManifest,
    held: impl Fn() -> Box<dyn HeldRows + 'a>,
) -> io::Result<WalWriter> {
    let deadline = Instant::now() + PEER_CREATE_TIMEOUT;
    loop {
        let attempt = match newest_gen(wal_dir)? {
            Some(newest) => go_on_in(wal_dir, newest, sealed_rows, &fresh, &held),
            None => WalWriter::create_or_resume(wal_dir, sealed_rows, fresh.clone()).map(Some),
        };
        match attempt {
            Ok(Some(log)) => {
                remember(wal_dir, log.generation());
                return Ok(log);
            }
            Ok(None) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound && Instant::now() < deadline => {
                std::thread::sleep(PEER_CREATE_POLL);
            }
            Err(e) => return Err(e),
        }
    }
}

/// Go on in the log that is `newest`, or in the one after it. `None` if there is a newer one
/// now.
fn go_on_in<'a>(
    wal_dir: &Path,
    mut newest: NewestGen,
    sealed_rows: u64,
    fresh: &WalManifest,
    held: impl Fn() -> Box<dyn HeldRows + 'a>,
) -> io::Result<Option<WalWriter>> {
    let left = take_left(wal_dir, &newest, sealed_rows)?;
    if left == LeftNext::Taken {
        return Ok(None);
    }
    if !newest.is_lost {
        // Also for an open that is refused: somebody may move the folder away then.
        remember(wal_dir, newest.generation);
        let manifest = read_manifest(&newest.dir)?;
        let resumed = resume_at_durable_point(&newest.dir, manifest, fresh, sealed_rows, &held);
        match resumed {
            // A stop between two seals of a log that hands over: it has no marker for them.
            Err(e) if left == LeftNext::Early && e.kind() == io::ErrorKind::InvalidData => {
                newest.is_lost = true;
            }
            resumed => {
                let log = resumed?;
                if left != LeftNext::None {
                    forget_left(wal_dir)?;
                }
                return Ok(Some(log));
            }
        }
    }
    let begun = begin_after(wal_dir, &newest, sealed_rows, fresh, held().as_mut())?;
    if left != LeftNext::None {
        forget_left(wal_dir)?;
    }
    Ok(begun)
}

/// Resume `gen` for an opener whose own manifest would be `fresh`. The
/// tables are compared before the cut: a refused opener may be looking at
/// the log of a running peer, whose last rows are not durable yet.
fn resume_at_durable_point<'a>(
    gen: &Path,
    manifest: WalManifest,
    fresh: &WalManifest,
    sealed_rows: u64,
    held: impl Fn() -> Box<dyn HeldRows + 'a>,
) -> io::Result<WalWriter> {
    check_manifest_tables(&manifest, fresh)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let (recovery, mut kept) = cut_to_durable_point(gen, &manifest, sealed_rows, held)?;
    if recovery.dropped > 0 {
        eprintln!(
            "wal: cut {} record(s) past clock {} in {} (appends after the last durable point \
             of the {sealed_rows} sealed rows)",
            recovery.dropped,
            recovery.fence_clock,
            gen.display()
        );
    }
    if let Some(damage) = recovery.damage {
        eprintln!(
            "ROWS LOST: {damage}. That is behind the last flush of the log, so the shard goes on \
             without what follows, the {} record(s) above among it. Writes after that flush, \
             which clients may have been told are stored, are gone: send them again",
            recovery.dropped
        );
    }
    let ledger = match kept.as_mut() {
        Some(kept) => kept.take_ledger(),
        None => {
            remove_note(gen)?;
            FenceLedger::reopened(recovery.fence_clock, sealed_rows)
        }
    };
    let mut writer = WalWriter::resume(gen, manifest)?;
    writer.fence = ledger.retiring(recovery.tombstones);
    writer.calls = match kept.as_mut() {
        Some(kept) => kept.take_calls(),
        None => recovery.calls,
    };
    writer.hold_kept(kept);
    Ok(writer)
}

/// Buffered writer for one generation directory. Bucket files open lazily
/// on the first record that routes to them; the manifest is on disk from
/// creation and atomically rewritten by [`WalWriter::update_manifest`]
/// until the first record lands, and by [`WalWriter::settle_vector_state`]
/// until the first vector does.
pub struct WalWriter {
    pub(super) dir: PathBuf,
    pub(super) manifest: WalManifest,
    pub(super) buckets: HashMap<u32, BucketWriter>,
    pub(super) markers: BucketWriter,
    pub(super) records_appended: u64,
    /// Whether one of those records is a vector.
    pub(super) holds_vectors: bool,
    pub(super) next_clock: u64,
    /// Clock of the last record that is no flush marker.
    pub(super) last_change: u64,
    /// The checksum of the last record appended.
    pub(super) last_crc: u32,
    pub(super) dirty: bool,
    pub(super) sources: Option<sources::Writer>,
    pub(super) fence: FenceLedger,
    /// Whether the log was reopened and has taken no record since: the
    /// first one goes under a new identity ([`WalManifest::log_id`]).
    pub(super) reopened: bool,
    /// Records behind the durable point that the shard has yet to apply.
    pub(super) kept: Option<KeptRows>,
    /// What the note of a stop beside this log covers.
    pub(super) noted: Noted,
    /// The files that the write being staged has gone to, and where they ended before.
    pub(super) touched: Option<Touched>,
    /// Whether a file still has records that were taken back.
    pub(super) owes_cut: bool,
    /// How the vectors of the log are stored, while the manifest can't say it.
    pub(super) owed_state: Option<(u32, VectorBackendConfig)>,
    /// Whether the log is lost and the one that follows it is written
    /// ([`Self::begin_next`]).
    pub(super) hands_over: bool,
    pub(super) trouble: Arc<Trouble>,
    /// The write calls whose rows are here, those of the kept records included.
    pub(super) calls: WriteCalls,
    /// What goes in front of the next row.
    pub(super) next_call: Option<LoggedWriteCall>,
    /// What the control plane has heard of the quiet of this log.
    pub(super) quiet_hold: super::hold::QuietHold,
}

impl WalWriter {
    /// Open a NEW generation (`manifest.generation`) inside `wal_dir`:
    /// fresh directory, manifest on disk, empty markers file. Any
    /// existing files in the directory are truncated — a create means
    /// "this generation starts now" (initial WAL, or rotation after a
    /// snapshot superseded the old log).
    ///
    /// Node startup must NOT use this directly: two nodes cold-starting
    /// the same shard would both create and clobber each other. Startup
    /// goes through [`open_or_create`], which converges concurrent
    /// first-openers on one generation.
    pub fn create(wal_dir: &Path, mut manifest: WalManifest) -> io::Result<Self> {
        check_geometry(&manifest)?;
        validate_derived(&manifest)?;
        manifest.format_version = FORMAT_VERSION;
        manifest.log_id = new_log_id()?;
        manifest.earlier.clear();
        manifest.took_in.clear();
        manifest.made_from = None;
        manifest.after_loss = None;
        let dir = gen_dir(wal_dir, manifest.generation);
        std::fs::create_dir_all(&dir)?;
        write_manifest(&dir, &manifest)?;
        reserve_note(&dir);
        Ok(Self {
            markers: BucketWriter::create(&markers_path(&dir))?,
            fence: FenceLedger::starting_over(manifest.started_over()),
            dir,
            manifest,
            buckets: HashMap::new(),
            records_appended: 0,
            holds_vectors: false,
            next_clock: 1,
            last_change: 0,
            last_crc: 0,
            dirty: false,
            sources: None,
            reopened: false,
            kept: None,
            noted: Noted::default(),
            touched: None,
            owes_cut: false,
            owed_state: None,
            hands_over: false,
            trouble: Arc::default(),
            calls: WriteCalls::default(),
            next_call: None,
            quiet_hold: Default::default(),
        })
    }

    /// Open generation `manifest.generation` for a node that does not
    /// know whether a peer is creating it at this moment: claim the
    /// generation directory atomically (`create_dir` fails
    /// `AlreadyExists` for every opener but the first) and populate it,
    /// or — once the peer's manifest is visible — resume the peer's
    /// generation instead. Every concurrent opener ends up with a valid
    /// writer onto ONE well-formed generation, the cold-start contract
    /// for twin nodes sharing shard files.
    ///
    /// A claimed-but-manifestless directory is a create in mid-flight;
    /// it is polled until `PEER_CREATE_TIMEOUT`, not mistaken for a
    /// resumable generation (an abandoned one still errors, just
    /// slower). Rotation keeps [`Self::create`]: there a pre-existing
    /// directory is stale state to truncate, not a peer to join.
    ///
    /// A resumed generation is cut back to the durable point of a catalog
    /// that seals `sealed_rows` rows, as [`open_or_create`] resumes one, so
    /// this writer knows which of its records are durable. One whose tables
    /// differ from `manifest`'s is refused and left as it is.
    pub fn create_or_resume(
        wal_dir: &Path,
        sealed_rows: u64,
        mut manifest: WalManifest,
    ) -> io::Result<Self> {
        check_geometry(&manifest)?;
        validate_derived(&manifest)?;
        manifest.format_version = FORMAT_VERSION;
        std::fs::create_dir_all(wal_dir)?;
        let dir = gen_dir(wal_dir, manifest.generation);
        let deadline = Instant::now() + PEER_CREATE_TIMEOUT;
        loop {
            match std::fs::create_dir(&dir) {
                Ok(()) => {
                    // Claimed: this caller materializes the generation.
                    if manifest.preexisting_vectors > 0 || manifest.preexisting_documents > 0 {
                        eprintln!(
                            "wal: shard already holds {} vectors / {} documents; the new \
                             log records them as preexisting — this shard can serve but cannot be \
                             resharded from this log (rebuild via InstallSnapshot for full history)",
                            manifest.preexisting_vectors,
                            manifest.preexisting_documents
                        );
                    }
                    manifest.begins(new_log_id()?);
                    write_manifest(&dir, &manifest)?;
                    reserve_note(&dir);
                    return Ok(Self {
                        markers: BucketWriter::create(&markers_path(&dir))?,
                        fence: FenceLedger::starting_over(manifest.started_over()),
                        dir,
                        manifest,
                        buckets: HashMap::new(),
                        records_appended: 0,
                        holds_vectors: false,
                        next_clock: 1,
                        last_change: 0,
                        last_crc: 0,
                        dirty: false,
                        sources: None,
                        reopened: false,
                        kept: None,
                        noted: Noted::default(),
                        touched: None,
                        owes_cut: false,
                        owed_state: None,
                        hands_over: false,
                        trouble: Arc::default(),
                        calls: WriteCalls::default(),
                        next_call: None,
                        quiet_hold: Default::default(),
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => match read_manifest(&dir) {
                    // A log that has just begun has no delete.
                    Ok(m) => {
                        let held = || Box::new(Unknown) as Box<dyn HeldRows>;
                        return resume_at_durable_point(&dir, m, &manifest, sealed_rows, held);
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound && Instant::now() < deadline => {
                        std::thread::sleep(PEER_CREATE_POLL);
                    }
                    Err(e) => return Err(e),
                },
                Err(e) => return Err(e),
            }
        }
    }

    /// Resume the generation in `gen_dir` after a restart: adopt its
    /// manifest, and for every existing bucket file and the markers file
    /// truncate any torn tail and continue its sequence.
    pub fn resume(gen_dir: &Path, manifest: WalManifest) -> io::Result<Self> {
        check_version(&manifest)?;
        validate_derived(&manifest)?;
        let mut buckets = HashMap::new();
        let mut max_clock = 0u64;
        let mut last_change = 0u64;
        let mut holds_vectors = false;
        for entry in std::fs::read_dir(gen_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(bucket) = parse_bucket_name(&name) {
                let path = entry.path();
                let scan = scan_records(&path)?;
                max_clock = max_clock.max(scan.max_clock);
                last_change = last_change.max(scan.last_change);
                holds_vectors |= scan.holds_vectors;
                buckets.insert(bucket, BucketWriter::open_append(&path, &scan)?);
            }
        }
        let markers = match scan_records(&markers_path(gen_dir)) {
            Ok(scan) => {
                max_clock = max_clock.max(scan.max_clock);
                last_change = last_change.max(scan.last_change);
                BucketWriter::open_append(&markers_path(gen_dir), &scan)?
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                BucketWriter::create(&markers_path(gen_dir))?
            }
            Err(e) => return Err(e),
        };
        let records_appended = buckets.values().map(BucketWriter::records).sum();
        reserve_note(gen_dir);
        Ok(Self {
            dir: gen_dir.to_path_buf(),
            manifest,
            buckets,
            markers,
            records_appended,
            holds_vectors,
            next_clock: max_clock.saturating_add(1).max(1),
            last_change,
            last_crc: 0,
            dirty: false,
            sources: None,
            fence: FenceLedger::default(),
            reopened: true,
            kept: None,
            noted: Noted::default(),
            touched: None,
            owes_cut: false,
            owed_state: None,
            hands_over: false,
            trouble: Arc::default(),
            calls: WriteCalls::default(),
            next_call: None,
            quiet_hold: Default::default(),
        })
    }

    pub fn manifest(&self) -> &WalManifest {
        &self.manifest
    }

    pub fn generation(&self) -> u64 {
        self.manifest.generation
    }

    /// The log's identity ([`WalManifest::log_id`]).
    pub fn log_id(&self) -> &str {
        &self.manifest.log_id
    }

    /// The identities this log wrote under before its restarts, oldest first.
    pub fn earlier(&self) -> &[super::EarlierLog] {
        &self.manifest.earlier
    }

    /// Put the records after a reopening under a new identity, on disk
    /// before the first of them is written.
    pub(super) fn renew_log_id(&mut self) -> io::Result<()> {
        let mut renewed = self.manifest.clone();
        renewed.renew_log_id(self.high_watermark())?;
        write_manifest(&self.dir, &renewed)?;
        self.manifest = renewed;
        self.reopened = false;
        Ok(())
    }

    pub fn high_watermark(&self) -> u64 {
        self.next_clock.saturating_sub(1)
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Adopt `dir` as this generation's directory after the caller
    /// renamed it there (compaction builds the rewritten generation in a
    /// work directory and moves it into the shard's WAL directory at
    /// cutover). The open file handles follow the rename; only the path
    /// new bucket files are created under changes. Refuses a directory
    /// whose manifest is not this writer's, or one for another
    /// generation number.
    pub fn relocate(&mut self, dir: PathBuf) -> io::Result<()> {
        let held = read_manifest(&dir)?;
        if held != self.manifest {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{} holds a manifest that is not this writer's generation {}",
                    dir.display(),
                    self.manifest.generation
                ),
            ));
        }
        if dir
            != gen_dir(
                dir.parent().unwrap_or(Path::new(".")),
                self.manifest.generation,
            )
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{} is not the directory of generation {}",
                    dir.display(),
                    self.manifest.generation
                ),
            ));
        }
        self.dir = dir;
        Ok(())
    }

    pub(super) fn bucket(&mut self, bucket: u32) -> io::Result<&mut BucketWriter> {
        if let std::collections::hash_map::Entry::Vacant(e) = self.buckets.entry(bucket) {
            e.insert(BucketWriter::create(&bucket_path(&self.dir, bucket))?);
        }
        Ok(self.buckets.get_mut(&bucket).expect("just inserted"))
    }
}
