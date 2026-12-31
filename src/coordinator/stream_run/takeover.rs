//! A copy that breaks after its scan.
//!
//! A row stream that resolves rerank candidates stays open once its scan is
//! certified: the coordinator asks each shard for the candidates of the rows
//! the answer keeps. The other copy of a shard cannot answer for rows it did
//! not scan, because a row id is one copy's own number for the row. So when a
//! copy breaks there, the run is dropped and the query runs once more with
//! the shard on its other copy.

use super::*;
use crate::coordinator::stream_transport::shard_failure;

/// How one run of a query ended.
pub(super) enum Pass {
    Answered(Box<StreamRunResult>),
    /// Its rows are of no use. What the next run is to know of the copies.
    Dropped(KnownCopies),
}

impl CoordinatorServiceImpl {
    /// Collect `run` and answer from it, unless `usable` says that its rows
    /// do not make an answer, or a copy broke that another can stand in for.
    pub(super) async fn pass<'q>(
        &self,
        mut run: StreamRun<'q>,
        usable: impl FnOnce(&mut StreamRun<'q>) -> Result<bool, Status>,
    ) -> Result<Pass, Status> {
        let resolved = match run.collect(self).await.and_then(|()| usable(&mut run)) {
            Ok(false) => return Ok(Pass::Dropped(run.drop_answer(self))),
            Ok(true) => run.resolve(self).await,
            Err(status) => Err(status),
        };
        match resolved {
            Ok(resolved) => Ok(Pass::Answered(Box::new(run.answer(self, resolved)))),
            Err(_) if run.other_copy_takes_over() => Ok(Pass::Dropped(run.drop_answer(self))),
            Err(status) => Err(run.end(status)),
        }
    }
}

impl StreamRun<'_> {
    /// Leave the shard whose copy broke after its scan to its other copy.
    /// False when none did, or the shard's other copy failed before it.
    fn other_copy_takes_over(&mut self) -> bool {
        let Some((shard, error)) = self.fanout.broke_after_scan.take() else {
            return false;
        };
        let untried = self.completion.failed_over[shard].is_none()
            && self.completion.replica_error[shard].is_none();
        if untried {
            self.fanout.copy_failed(shard, &error);
            self.set_rows_aside(shard, &error);
        } else {
            self.fanout.broke_after_scan = Some((shard, error));
        }
        untried
    }

    /// The error a run ends the query with. A copy that broke after its scan
    /// is marked here, and weighed with the failure of the copy before it.
    pub(super) fn end(&mut self, status: Status) -> Status {
        let Some((shard, error)) = self.fanout.broke_after_scan.take() else {
            return status;
        };
        let error = self.copy_error(shard, &error);
        self.fanout.mark_failed(shard, &error);
        shard_failure(shard, &error)
    }
}
