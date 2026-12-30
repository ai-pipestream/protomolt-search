//! Issues about what a shard's answer may lack: a beam that was full, rows
//! dropped after they had raised the floor.

use super::RequestScope;
use crate::pb::{QueryIssue, QueryIssueReason, QueryStage};

impl RequestScope {
    /// Record that the answer dropped a lost shard's primary rows that had
    /// already raised a floor: the answer may be short.
    pub(crate) fn pruned_by_dropped_rows(&self, shard: usize, stage: QueryStage) {
        self.state().issues.push(QueryIssue {
            reason: QueryIssueReason::PrunedByDroppedRows as i32,
            stage: stage as i32,
            shard: Some(shard as u32),
            target: self.primaries[shard].clone(),
            detail: "the rows of the shard's failed copy, dropped for its other copy's, had already raised the \
                     floor that pruned the other shards: the answer may hold fewer rows than \
                     asked"
                .into(),
            rows_retained: 0,
        });
    }

    /// Record that a shard returned all `rows` of its beam of `beam`, and
    /// that its lowest row still made the answer: the shard may hold more
    /// of the answer than its reply carried.
    pub(crate) fn beam_full(&self, shard: usize, stage: QueryStage, beam: u32, rows: usize) {
        self.state().issues.push(QueryIssue {
            reason: QueryIssueReason::ShardBeamFull as i32,
            stage: stage as i32,
            shard: Some(shard as u32),
            target: self.primaries[shard].clone(),
            detail: format!(
                "the shard returned all {rows} rows of its beam of {beam}, and its lowest row made \
                 the answer: rows of the answer past its beam may be missing"
            ),
            rows_retained: 0,
        });
    }
}
