//! The product shards' rows as the clustered backend's record has them. A
//! read goes on without a shard that numbered its rows anew since the
//! backend was built, and a search that such a change overtakes fails.

use super::*;
use crate::backend_rows::is_out_of_date;
use crate::pb::{CheckBackendRowsRequest, CheckBackendRowsResponse};

impl CoordinatorServiceImpl {
    /// Have the request check the shards' rows again before it answers.
    pub(super) fn note_backend_read(&self) {
        if let Some(scope) = &self.request_scope {
            scope.reads_backend();
        }
    }

    /// What each product shard the request still asks answers to one check
    /// against the backend's record, in shard order.
    async fn asked_backend_rows(
        &self,
    ) -> Result<Vec<(usize, Duration, Result<CheckBackendRowsResponse, Status>)>, Status> {
        self.note_backend_read();
        let deadline = self.fanout_deadline();
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if self.shard_lost(shard) {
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

    /// The rows of each product shard the request still asks, in shard
    /// order. A shard that does not answer, or holds other rows than the
    /// backend was built from, is lost at `stage`.
    async fn product_rows(
        &self,
        stage: QueryStage,
    ) -> Result<Vec<(usize, CheckBackendRowsResponse)>, Status> {
        let mut held = Vec::with_capacity(self.node_addrs.len());
        for (shard, elapsed, answer) in self.asked_backend_rows().await? {
            match answer {
                Ok(rows) => held.push((shard, rows)),
                Err(error) if self.lose_shard(shard, stage, &error, elapsed) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(held)
    }

    /// Whether any product shard holds a tombstoned row. A delete that lands
    /// after this reading is concurrent with the search that made it.
    pub(super) async fn any_product_row_deleted(&self, stage: QueryStage) -> Result<bool, Status> {
        let held = self.product_rows(stage).await?;
        Ok(held.iter().any(|(_, rows)| rows.deleted_rows != 0))
    }

    /// Refuse to score rows the product shards name on a backend that knows
    /// them, or some of them, under other ids. No shard is left out here:
    /// its rows are in the pool already.
    pub(in crate::coordinator) async fn require_backend_rows(&self) -> Result<(), Status> {
        for (_, _, answer) in self.asked_backend_rows().await? {
            answer?;
        }
        Ok(())
    }

    /// Check, once every read of a search is done, that no product shard
    /// numbered its rows anew under it: rows the backend named could then
    /// have been read as other rows. A shard that is gone by now cannot say:
    /// the rows it gave stay, and the answer reports the shard as lost.
    pub(in crate::coordinator) async fn recheck_backend_rows(&self) -> Result<(), Status> {
        for (shard, elapsed, answer) in self.asked_backend_rows().await? {
            match answer {
                Ok(_) => {}
                Err(error) if is_out_of_date(&error) => {
                    return Err(Status::unavailable(format!(
                        "shard {shard} changed while this search read it: {}",
                        error.message()
                    )))
                }
                Err(error) if self.lose_shard(shard, QueryStage::Dense, &error, elapsed) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Product ownership ranges, independent of vector shard cuts. Hybrid
    /// provenance, BM25 rescoring, and lineage lookup all route by this map;
    /// the clustered provider remains unaware of product shard meaning. A
    /// shard the request goes on without has no range.
    pub(in crate::coordinator) async fn product_label_ranges(
        &self,
        stage: QueryStage,
    ) -> Result<Vec<ProductLabelRange>, Status> {
        let held = self.product_rows(stage).await?;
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
