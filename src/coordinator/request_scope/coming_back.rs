//! What a request records about shards that have started again and do not
//! hold all their rows yet.

use tonic::Status;

use super::RequestScope;
use crate::pb::{QueryCoverage, QueryIssue, QueryIssueReason, QueryStage, RowsComingBack};

const REASON: i32 = QueryIssueReason::RowsComingBack as i32;

/// What a shard said of itself.
#[derive(Clone)]
pub(super) struct ComingBack {
    told: RowsComingBack,
    target: String,
}

impl ComingBack {
    /// The one issue the shard has for it, however many of the request's
    /// calls it answered. It names no stage: the rows are away from all.
    pub(super) fn issue(&self, shard: usize) -> QueryIssue {
        QueryIssue {
            reason: REASON,
            stage: QueryStage::Unspecified as i32,
            shard: Some(shard as u32),
            target: self.target.clone(),
            detail: self.told.detail(),
            rows_retained: 0,
        }
    }
}

/// The shards of `coming_back` as issues, those left out for which a relay
/// has passed up its children's own.
pub(super) fn issues<'a>(
    coming_back: &'a [Option<ComingBack>],
    relayed: &'a [Vec<QueryIssue>],
) -> impl Iterator<Item = QueryIssue> + 'a {
    coming_back
        .iter()
        .zip(relayed)
        .enumerate()
        .filter(|(_, (_, relayed))| relayed.iter().all(|issue| issue.reason != REASON))
        .filter_map(|(shard, (told, _))| Some(told.as_ref()?.issue(shard)))
}

/// Take back from the shards `coverage` calls complete those that said
/// they lack rows.
pub(super) fn short_of(mut coverage: QueryCoverage, told: Option<&ComingBack>) -> QueryCoverage {
    let short = told.map_or(0, |shard| shard.told.shards.max(1));
    // A relay's own coverage may count them as partial already.
    let more = short
        .saturating_sub(coverage.shards_partial)
        .min(coverage.shards_complete);
    coverage.shards_complete -= more;
    coverage.shards_partial += more;
    coverage
}

impl RequestScope {
    /// Whether the answer may go on without rows a shard is still bringing
    /// back. Holding the request to its shards changes nothing here: they
    /// were short before.
    pub(super) fn serves_without_rows(&self) -> bool {
        self.policy.allow_partial && !self.state().every_row_needed
    }

    /// Whether `shard` said that it is still bringing back rows.
    pub(crate) fn lacks_rows(&self, shard: usize) -> bool {
        self.state().coming_back[shard].is_some()
    }

    /// Record that shard `shard`, asked at `target`, answers without rows it
    /// is still bringing back. Fails when the request takes no partial
    /// answer, or runs a route that needs every row.
    pub(crate) fn rows_coming_back(
        &self,
        shard: usize,
        target: &str,
        told: RowsComingBack,
    ) -> Result<(), Status> {
        if !self.serves_without_rows() {
            return Err(told.refusal(shard, target));
        }
        let mut state = self.state();
        let more = state.coming_back[shard]
            .as_ref()
            .is_none_or(|held| (held.told.shards, held.told.rows) < (told.shards, told.rows));
        if more {
            state.coming_back[shard] = Some(ComingBack {
                told,
                target: target.to_string(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "coming_back_tests.rs"]
mod tests;
