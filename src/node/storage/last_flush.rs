//! The flush of an orderly stop, and what it does with the rows that are
//! not sealed then.

use tokio::sync::OwnedRwLockWriteGuard;

use super::log_healing::look_after;
use super::seal::{keep_state_of_unsealed_vectors, TailSeal};
use crate::node::*;

/// How often a stop tries again to keep the rows in a log that can't be written: what closes
/// with the process gives files back, and an operator can make room.
const TRIES_TO_KEEP: u32 = 3;
const BETWEEN_TRIES: std::time::Duration = std::time::Duration::from_secs(1);

/// How a shard is left by the last flush of its process.
///
/// No write reaches the shard while this value lives. One that came after
/// the flush would be acknowledged and lost, so keep it until the process
/// ends.
pub struct LastFlush {
    pub flushed: Result<FlushResponse, Status>,
    /// The rows that no segment holds.
    pub unsealed: u64,
    /// Whether the next start has them, with everything else that was
    /// written, or why not.
    pub kept: Result<(), String>,
    _writes: Option<OwnedRwLockWriteGuard<()>>,
}

impl NodeServiceImpl {
    /// Flush the shard for the last time. A row that lacks its vector is not
    /// sealed: that would end vector ingest on the shard for good. The log
    /// keeps it for the next start, with every row behind it.
    pub async fn flush_before_exit(&self) -> LastFlush {
        // Whoever brings back the rows of an earlier stop holds the gate, and
        // can wait for an analysis server. They stay in the log instead.
        let writes = match self.leave_rows_in_the_log() {
            true => None,
            false => Some(Arc::clone(&self.mutation_gate).write_owned().await),
        };
        let node = self.clone();
        let last = tokio::task::spawn_blocking(move || node.flush_last(writes)).await;
        last.unwrap_or_else(|error| {
            let error = format!("the last flush ended: {error}");
            LastFlush {
                flushed: Err(Status::internal(error.clone())),
                unsealed: 0,
                kept: Err(error),
                _writes: None,
            }
        })
    }

    /// Have the rows that are still on their way back stay in the log.
    /// False when there are none.
    fn leave_rows_in_the_log(&self) -> bool {
        let mut guard = write_shard(&self.state);
        match guard.wal.as_mut() {
            Some(wal) => wal.leave_rows_for_the_next_start(),
            None => false,
        }
    }

    fn flush_last(&self, writes: Option<OwnedRwLockWriteGuard<()>>) -> LastFlush {
        // The last chance of a log that takes no record at the moment.
        look_after(&self.state);
        let flushed = self.flush_index_with(self.mode_of_the_last_flush());
        let mut last = self.keep_the_rest(flushed);
        for _ in 0..TRIES_TO_KEEP {
            if last.kept.is_ok() || !self.cannot_log() {
                break;
            }
            std::thread::sleep(BETWEEN_TRIES);
            look_after(&self.state);
            last = self.keep_the_rest(last.flushed);
        }
        last._writes = writes;
        last
    }

    /// The rows that no segment holds. A shard that lives in memory alone has no next start.
    fn rows_to_lose(&self, guard: &ShardState) -> u64 {
        match self.config.index_path {
            Some(_) => unsealed_rows(guard),
            None => 0,
        }
    }

    /// The rows that a stop without a last flush loses.
    pub fn rows_no_flush_has_sealed(&self) -> u64 {
        self.rows_to_lose(&read_shard(&self.state))
    }

    fn cannot_log(&self) -> bool {
        let guard = read_shard(&self.state);
        guard
            .wal
            .as_ref()
            .is_some_and(|it| it.cannot_log().is_some())
    }

    fn keep_the_rest(&self, flushed: Result<FlushResponse, Status>) -> LastFlush {
        let mut guard = write_shard(&self.state);
        let unsealed = self.rows_to_lose(&guard);
        let kept = match &flushed {
            Ok(_) if unsealed == 0 => Ok(()),
            _ => self.keep_in_the_log(&mut guard),
        };
        LastFlush {
            flushed,
            unsealed,
            kept,
            _writes: None,
        }
    }

    /// Without a log, a shard that has not held one vector keeps its
    /// documents. They may be all it was to hold, and there is nothing else
    /// on it to lose.
    fn mode_of_the_last_flush(&self) -> TailSeal {
        let guard = read_shard(&self.state);
        let provider = guard.index.as_ref().and_then(VectorIndex::as_segmented);
        let holds_vectors = provider.is_some_and(|provider| {
            let set = provider.snapshot();
            !provider.tail().is_empty() || (0..set.len()).any(|i| set.vector(i).is_some())
        });
        match guard.wal.is_some() || holds_vectors {
            true => TailSeal::Deferred,
            false => TailSeal::Any,
        }
    }

    /// Have the next start go on with everything the log holds.
    fn keep_in_the_log(&self, guard: &mut ShardState) -> Result<(), String> {
        let refusal = |status: Status| status.message().to_string();
        // The next open would roll the cutover back and take the older log.
        guard.check_catalog_publication().map_err(refusal)?;
        self.check_no_stranded_marker(guard).map_err(refusal)?;
        if guard.pending_compaction.is_some() {
            return Err("a compaction is not finished".into());
        }
        let (Some(index_path), true) = (self.config.index_path.as_ref(), guard.wal.is_some())
        else {
            return Err("the shard has no log".into());
        };
        keep_state_of_unsealed_vectors(guard, index_path).map_err(refusal)?;
        let wal = guard.wal.as_mut().expect("checked above");
        wal.keep_for_the_next_start()
            .map_err(|error| format!("write {}: {error}", wal::note_path(wal.dir()).display()))
    }
}
