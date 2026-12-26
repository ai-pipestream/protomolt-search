//! The product shards' rows as the clustered backend's record has them. A
//! read goes on without a shard that numbered its rows anew since the
//! backend was built, and a search that such a change overtakes fails.

use super::*;
use crate::backend_rows::is_out_of_date;
use crate::pb::{CheckBackendRowsRequest, CheckBackendRowsResponse};
use crate::placement::ShardMask;
use std::collections::HashSet;

type RowsAnswer = (usize, Duration, Result<CheckBackendRowsResponse, Status>);

impl CoordinatorServiceImpl {
    /// Have the request check the rows of `shard` again before it answers
    /// when they `may_stand` in the answer.
    pub(super) fn note_backend_read(&self, shard: usize, may_stand: bool) {
        if let Some(scope) = &self.request_scope {
            scope.stands_behind_backend(shard, may_stand);
        }
    }

    /// The reading of the skip mask the clustered routes go by: under a
    /// document view every shard is asked.
    pub(super) fn backend_mask<'m>(&self, mask: Option<&'m ShardMask>) -> Option<&'m ShardMask> {
        mask.filter(|_| self.document_visibility.is_none())
    }

    /// What each product shard that `wanted` names and the request still
    /// asks answers to one check against the backend's record, in shard
    /// order.
    async fn asked_backend_rows(
        &self,
        wanted: impl Fn(usize) -> bool,
    ) -> Result<Vec<RowsAnswer>, Status> {
        let deadline = self.fanout_deadline();
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if !wanted(shard) || self.shard_lost(shard) {
                continue;
            }
            let request = CheckBackendRowsRequest {
                built_from: Some(self.clustered_built_from.as_ref().clone()),
            };
            let mut client = self.node_client(node)?;
            let asked = self.shard_call(shard, deadline);
            let task = tokio::spawn(async move {
                let started = std::time::Instant::now();
                let what = format!("the backend's rows of shard {shard}");
                let answer = asked
                    .answer(&what, client.check_backend_rows(request))
                    .await;
                (started.elapsed(), answer)
            });
            tasks.push((shard, task));
        }
        let mut answers = Vec::with_capacity(tasks.len());
        for (shard, task) in tasks {
            let (elapsed, answer) = task
                .await
                .map_err(|error| Status::internal(format!("product shard task failed: {error}")))?;
            answers.push((shard, elapsed, answer));
        }
        Ok(answers)
    }

    /// The rows of each product shard that `mask` keeps and the request
    /// still asks, in shard order. A shard that does not answer, or holds
    /// other rows than the backend was built from, is lost at `stage`.
    async fn product_rows(
        &self,
        mask: Option<&ShardMask>,
        stage: QueryStage,
    ) -> Result<Vec<(usize, CheckBackendRowsResponse)>, Status> {
        let mask = self.backend_mask(mask);
        let kept = |shard: usize| mask.is_none_or(|mask| !mask.skipped[shard]);
        let mut held = Vec::with_capacity(self.node_addrs.len());
        for (shard, elapsed, answer) in self.asked_backend_rows(kept).await? {
            match answer {
                Ok(rows) => {
                    self.note_backend_read(shard, true);
                    held.push((shard, rows));
                }
                Err(error) if self.lose_shard(shard, stage, &error, elapsed) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(held)
    }

    /// Whether the backend may name a row that no product shard has live: a
    /// deleted one, or one of a shard its record names and this coordinator
    /// does not serve. A delete that lands after this reading is concurrent
    /// with the search that made it.
    pub(super) async fn backend_holds_other_rows(&self, stage: QueryStage) -> Result<bool, Status> {
        let held = self.product_rows(None, stage).await?;
        let confirmed: HashSet<u64> = held
            .iter()
            .flat_map(|(_, rows)| rows.recorded_first_ids.iter().copied())
            .collect();
        let recorded = &self.clustered_built_from.shards;
        Ok(held.iter().any(|(_, rows)| rows.deleted_rows != 0)
            || recorded.iter().any(|r| !confirmed.contains(&r.first_id)))
    }

    /// Which of the rows `ids`, which the product shards named, the backend
    /// has: those that their own shard's entry of the record covers. A row
    /// the shard was given since may have an id that the backend knows as
    /// another row's. A shard that fails the check and holds none of `ids`
    /// changes nothing. One that may hold some is not left out: its rows are
    /// in the pool already, so the `stage` is refused.
    pub(in crate::coordinator) async fn rows_the_backend_has(
        &self,
        ids: &[u64],
        stage: &str,
    ) -> Result<Vec<u64>, Status> {
        self.refuse_kept_rows(ids, stage)?;
        let mut unclaimed: HashSet<u64> = ids.iter().copied().collect();
        let mut known = Vec::with_capacity(unclaimed.len());
        let mut refused = None;
        for (shard, _, answer) in self.asked_backend_rows(|_| true).await? {
            let rows = match answer {
                Ok(rows) => rows,
                Err(error) => {
                    refused = refused.or(Some(error));
                    continue;
                }
            };
            let end = rows.first_id.saturating_add(rows.rows);
            let own: Vec<u64> = unclaimed
                .extract_if(|id| (rows.first_id..end).contains(id))
                .collect();
            if !own.is_empty() {
                self.note_backend_read(shard, true);
            }
            let recorded = self.clustered_built_from.shards.iter();
            let recorded: Vec<_> = recorded
                .filter(|entry| rows.recorded_first_ids.contains(&entry.first_id))
                .map(|entry| entry.first_id..entry.first_id.saturating_add(entry.rows))
                .collect();
            let has = |id: &u64| recorded.iter().any(|range| range.contains(id));
            known.extend(own.into_iter().filter(has));
        }
        match refused {
            Some(error) if !unclaimed.is_empty() => Err(error),
            _ => {
                known.sort_unstable();
                Ok(known)
            }
        }
    }

    /// Check, once every read of a search is done, that each shard whose rows
    /// the answer may hold still numbers them as the backend does: rows the
    /// backend named could otherwise have been read as other rows. Returns
    /// the shards that did not say. A shard that numbered its rows anew
    /// fails the search.
    async fn silent_backend_shards(&self) -> Result<Vec<(usize, Duration, Status)>, Status> {
        let behind = self.entered()?.behind_backend();
        let mut silent = Vec::new();
        for (shard, elapsed, answer) in self.asked_backend_rows(|shard| behind[shard]).await? {
            match answer {
                Ok(_) => {}
                Err(error) if is_out_of_date(&error) => {
                    return Err(Status::unavailable(format!(
                        "shard {shard} changed while this search read it: {}",
                        error.message()
                    )))
                }
                Err(error) => silent.push((shard, elapsed, error)),
            }
        }
        Ok(silent)
    }

    /// Whether every shard whose rows the answer may hold confirmed them.
    /// When one did not, what the run found is dropped, and the search has
    /// to run again without that shard: nobody can tell whether the rows it
    /// gave, or the parents it gave them, are the ones the backend meant.
    pub(in crate::coordinator) async fn backend_rows_confirmed(&self) -> Result<bool, Status> {
        let silent = self.silent_backend_shards().await?;
        let behind = self.entered()?.behind_backend();
        let lost = |shard: usize| behind[shard] && self.shard_lost(shard);
        if silent.is_empty() && !(0..behind.len()).any(lost) {
            return Ok(true);
        }
        self.forget_dropped_run();
        for (shard, elapsed, error) in silent {
            if !self.lose_shard(shard, QueryStage::Dense, &error, elapsed) {
                return Err(error);
            }
        }
        Ok(false)
    }

    /// The check of a `Query`, whose every read was at the versions it
    /// pinned before it first asked for the backend's rows. The rows of a
    /// shard that is gone by now are right, and stay.
    pub(in crate::coordinator) async fn recheck_pinned_backend_rows(&self) -> Result<(), Status> {
        for (shard, elapsed, error) in self.silent_backend_shards().await? {
            if !self.lose_shard(shard, QueryStage::Dense, &error, elapsed) {
                return Err(error);
            }
        }
        Ok(())
    }

    /// Product ownership ranges, independent of vector shard cuts. Hybrid
    /// provenance, BM25 rescoring, and lineage lookup all route by this map;
    /// the clustered provider remains unaware of product shard meaning. A
    /// shard that `mask` skips, or that the request goes on without, has no
    /// range.
    pub(in crate::coordinator) async fn product_label_ranges(
        &self,
        mask: Option<&ShardMask>,
        stage: QueryStage,
    ) -> Result<Vec<ProductLabelRange>, Status> {
        let held = self.product_rows(mask, stage).await?;
        let mut ranges = Vec::with_capacity(held.len());
        for (shard, held) in held {
            if held.rows == 0 {
                continue;
            }
            let end = held.first_id.checked_add(held.rows).ok_or_else(|| {
                Status::failed_precondition("product shard label range overflows u64")
            })?;
            ranges.push(ProductLabelRange {
                start: held.first_id,
                end,
                shard: shard as u32,
            });
        }
        ranges.sort_unstable_by_key(|range| range.start);
        for pair in ranges.windows(2) {
            if pair[1].start < pair[0].end {
                return Err(Status::failed_precondition(format!(
                    "product shard label ranges overlap: [{}, {}) and [{}, {})",
                    pair[0].start, pair[0].end, pair[1].start, pair[1].end
                )));
            }
        }
        Ok(ranges)
    }
}
