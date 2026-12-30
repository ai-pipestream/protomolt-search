//! Which columns of a filter the children know that the filter rules out.

use std::time::Duration;

use tonic::Status;

use super::fanout::fan_out;
use super::merge_util::KnownFlags;
use crate::coordinator::{CoordinatorServiceImpl, RequestFilters};
use crate::placement::ShardMask;

/// How long a call may take that has to end by `deadline`.
pub(super) fn time_left(deadline: tokio::time::Instant) -> Duration {
    deadline.saturating_duration_since(tokio::time::Instant::now())
}

impl KnownFlags {
    /// Ask the children that `mask` rules out for the columns of `filters` that
    /// no other child knows: one of them may have such a column, and the parent
    /// would refuse it as misspelled. Costs nothing when every column is known.
    pub(super) async fn ask_the_ruled_out(
        &mut self,
        frozen: &CoordinatorServiceImpl,
        children: &[String],
        filters: &RequestFilters,
        mask: Option<&ShardMask>,
        timeout: Option<Duration>,
    ) -> Result<(), Status> {
        let Some(mask) = mask.filter(|_| self.geo.iter().chain(&self.tree).any(|known| !known))
        else {
            return Ok(());
        };
        let asked = |shard: usize| mask.skipped[shard] && !frozen.shard_lost(shard);
        let requests = (0..children.len()).map(|shard| {
            asked(shard).then(|| crate::pb::FilterBitmapRequest {
                geo_filters: filters.geo.clone(),
                filter: filters.tree.clone(),
                ..Default::default()
            })
        });
        let answers = fan_out(
            frozen,
            children,
            requests.collect(),
            timeout,
            "filter bitmap",
            |mut link, request| async move { link.resolve_filter_bitmap(request).await },
        );
        for (shard, answer) in answers.await? {
            self.merge(
                shard,
                None,
                &answer.geo_columns_known,
                &answer.filter_columns_known,
            )?;
        }
        Ok(())
    }
}
