//! Clustered vector routing and product-local result assembly.

#[cfg(feature = "net")]
mod candidates;
#[cfg(feature = "net")]
mod parent_collapse;

#[cfg(feature = "net")]
use super::lineage::LineageFailure;
use super::*;
#[cfg(feature = "net")]
use crate::pb::QueryStage;

#[cfg(feature = "net")]
#[derive(Clone, Copy, Debug)]
pub(super) struct ProductLabelRange {
    pub(super) start: u64,
    pub(super) end: u64,
    pub(super) shard: u32,
}

#[cfg(feature = "net")]
impl ProductLabelRange {
    pub(super) fn contains(self, label: u64) -> bool {
        label >= self.start && label < self.end
    }
}

#[cfg(feature = "net")]
pub(super) struct ClusteredVectorResult {
    pub(super) hits: Vec<(u64, f32)>,
    /// Product shards the filter pass's placement mask skipped.
    pub(super) shards_skipped: u32,
}

impl CoordinatorServiceImpl {
    /// This request's one reading of the skip mask for the clustered
    /// backend: its filter pass asks the shards the reading keeps. A
    /// document view consults every shard.
    #[cfg(feature = "net")]
    pub(super) fn clustered_mask(
        &self,
        request_id: &str,
        filters: &RequestFilters,
    ) -> Option<crate::placement::ShardMask> {
        #[cfg(test)]
        open_hooks::reach(request_id, open_hooks::Point::BeforeMask);
        let mask = self
            .document_visibility
            .is_none()
            .then(|| self.shard_mask(filters.tree.as_ref()))
            .flatten();
        #[cfg(test)]
        open_hooks::reach(request_id, open_hooks::Point::AfterMask);
        #[cfg(not(test))]
        let _ = request_id;
        mask
    }

    /// Open the clustered backend's candidate stream under the request's
    /// filter, resolved on the shards `mask` keeps. The backend is one
    /// index over the whole fleet, so every shard `mask` keeps stands
    /// behind what it answers. The rows of a shard the request goes on
    /// without are left out of the filter; `stage` names the read in the
    /// issue of a shard that is lost here.
    #[cfg(feature = "net")]
    pub(super) async fn open_clustered_stream(
        &self,
        request_id: &str,
        vector: &[f32],
        filters: &RequestFilters,
        mask: Option<&crate::placement::ShardMask>,
        (stage, initial_floor): (QueryStage, Option<f32>),
    ) -> Result<crate::clustered_turbovec::ClusteredCandidateStream, Status> {
        // Every clustered candidate stream opens here: no shard checks the
        // field or the model on this route, so check both before reading.
        self.check_clustered_field()?;
        let backend = self.clustered_vectors.as_ref().ok_or_else(|| {
            Status::failed_precondition("clustered TurboVec backend is not configured")
        })?;
        let mask = mask.filter(|_| self.document_visibility.is_none());
        let allowed = self
            .clustered_labels_under(request_id, filters, mask, stage)
            .await?;
        let stream = backend
            .candidate_stream(request_id, vector.to_vec(), allowed, initial_floor)
            .await?;
        self.every_shard_answered(mask);
        Ok(stream)
    }

    /// Resolve a product filter into one packed stable-id bitmap per product
    /// shard for a vector provider that owns neither document columns nor
    /// tombstones. No filter remains `None` while every row of the fleet is
    /// live and there, and every shard is asked. Otherwise the bitmaps carry the
    /// live rows of the shards the request still asks, since the provider would
    /// answer with the deleted rows, with those of a lost shard and with those
    /// a shard is still bringing back. An
    /// explicitly present empty bitmap set is an intentional match-none set
    /// and stays distinguishable at the provider boundary. `mask` is the
    /// caller's reading of the skip mask, so a round that also fans out by
    /// it skips the same shards in both.
    #[cfg(feature = "net")]
    async fn clustered_labels_under(
        &self,
        request_id: &str,
        filters: &RequestFilters,
        mask: Option<&crate::placement::ShardMask>,
        stage: QueryStage,
    ) -> Result<Option<ClusteredLabelFilter>, Status> {
        let unfiltered =
            filters.geo.is_empty() && filters.tree.is_none() && self.document_visibility.is_none();
        if unfiltered
            && !self.any_product_row_deleted(stage).await?
            && !self.any_shard_lost()
            && !self.any_shard_lacks_rows()
        {
            return Ok(None);
        }

        if let Some(fields) = &self.field_permissions {
            fields.filter(&filters.geo, filters.tree.as_ref())?;
        }
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut visibility_known = vec![false; scope.column_count()];
        let tasks = self.spawn_filter_bitmaps(filters, mask)?;
        #[cfg(test)]
        open_hooks::record_opened(
            request_id,
            (0..self.node_addrs.len())
                .map(|shard| tasks.iter().any(|(asked, _)| *asked == shard))
                .collect(),
        );
        #[cfg(not(test))]
        let _ = request_id;

        let mut known = Self::filter_known(filters, mask);
        let mut bitmaps = Vec::with_capacity(tasks.len());
        for (shard, task) in tasks {
            let Some(response) = self.kept_answer(shard, stage, task).await? else {
                continue;
            };
            known.merge_shard(
                shard,
                &response.geo_columns_known,
                &response.filter_columns_known,
            )?;
            let response = Self::membership_from_filter(response);
            self.check_read_view(shard, &scope, &response, &mut visibility_known)?;
            if let Some(bitmap) = checked_label_bitmap(response)? {
                bitmaps.push(bitmap);
            }
        }
        self.check_visibility_columns(&visibility_known)?;
        known.refuse_unknown(filters)?;
        refuse_overlapping_bitmaps(&mut bitmaps)?;
        Ok(Some(ClusteredLabelFilter::Bitmaps(bitmaps)))
    }

    /// Whether any product shard holds a tombstoned row. A delete that lands
    /// after this reading is concurrent with the search that made it.
    #[cfg(feature = "net")]
    async fn any_product_row_deleted(&self, stage: QueryStage) -> Result<bool, Status> {
        let reports = self.product_health("the deleted-row count", stage).await?;
        Ok(reports.iter().any(|(_, health)| health.deleted_docs != 0))
    }

    /// The answer of one shard's task, or nothing for a shard the request
    /// goes on without.
    #[cfg(feature = "net")]
    async fn kept_answer<T>(
        &self,
        shard: usize,
        stage: QueryStage,
        task: ProductTask<T>,
    ) -> Result<Option<T>, Status> {
        let (elapsed, answer) = task
            .await
            .map_err(|error| Status::internal(format!("product shard task failed: {error}")))?;
        match answer {
            Ok(answer) => Ok(Some(answer)),
            Err(error) if self.lose_shard(shard, stage, &error, elapsed) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The health of each product shard the request still asks, in shard
    /// order. `what` names the fact it is read for in the error of a shard
    /// that does not answer.
    #[cfg(feature = "net")]
    async fn product_health(
        &self,
        what: &'static str,
        stage: QueryStage,
    ) -> Result<Vec<(usize, crate::pb::HealthResponse)>, Status> {
        let deadline = self.fanout_deadline();
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if self.shard_lost(shard) {
                continue;
            }
            let mut client = self.node_client(node)?;
            let asked = self.shard_call(shard, deadline);
            let task = tokio::spawn(async move {
                let started = std::time::Instant::now();
                let what = format!("{what} of shard {shard}");
                let answer = asked.answer(&what, client.health(HealthRequest {})).await;
                (started.elapsed(), answer)
            });
            tasks.push((shard, task));
        }
        let mut reports = Vec::with_capacity(tasks.len());
        for (shard, task) in tasks {
            let report = self.kept_answer(shard, stage, task).await?;
            reports.extend(report.map(|report| (shard, report)));
        }
        Ok(reports)
    }

    #[cfg(feature = "net")]
    /// Product ownership ranges, independent of vector shard cuts. Hybrid
    /// provenance, BM25 rescoring, and lineage lookup all route by this map;
    /// the clustered provider remains unaware of product shard meaning. A
    /// shard the request goes on without has no range.
    pub(super) async fn product_label_ranges(
        &self,
        stage: QueryStage,
    ) -> Result<Vec<ProductLabelRange>, Status> {
        let reports = self.product_health("the label range", stage).await?;
        let mut ranges = Vec::with_capacity(reports.len());
        for (shard, health) in reports {
            let shard = shard as u32;
            let count = health.num_vectors.max(health.bm25_docs);
            if count == 0 {
                continue;
            }
            let end = health.slot_offset.checked_add(count).ok_or_else(|| {
                Status::failed_precondition("product shard label range overflows u64")
            })?;
            ranges.push(ProductLabelRange {
                start: health.slot_offset,
                end,
                shard,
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

    #[cfg(feature = "net")]
    pub(super) fn product_owner(ranges: &[ProductLabelRange], label: u64) -> Result<u32, Status> {
        ranges
            .iter()
            .copied()
            .find(|range| range.contains(label))
            .map(|range| range.shard)
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "clustered TurboVec label {label} has no product shard owner"
                ))
            })
    }

    #[cfg(feature = "net")]
    /// Resolve lineage in compact batches on the owning product shards. A
    /// document without stored lineage parents itself under the same tagged
    /// domain as the embedded path; raw document text never crosses this seam.
    /// A row deleted since its shard listed the live ones has no parent here.
    /// None when the request goes on without a shard that failed the read.
    pub(super) async fn product_parent_ids(
        &self,
        ranges: &[ProductLabelRange],
        labels: &[u64],
    ) -> Result<Option<HashMap<u64, u64>>, Status> {
        let mut by_shard: HashMap<usize, Vec<u64>> = HashMap::new();
        for &label in labels {
            by_shard
                .entry(Self::product_owner(ranges, label)? as usize)
                .or_default()
                .push(label);
        }
        let selection =
            crate::lineage::LineageSelection::new(&[crate::pb::LineageField::ParentId as i32])?;
        let read = self
            .read_lineage_of(labels, &selection, Some(&by_shard))
            .await;
        let read = match read {
            Ok(read) => read,
            Err(LineageFailure {
                shard: Some((shard, elapsed)),
                error,
            }) if self.lose_shard(shard, QueryStage::Dense, &error, elapsed) => return Ok(None),
            Err(failure) => return Err(failure.error),
        };
        let parents = read
            .into_iter()
            .map(|(id, (parent, _))| (id, parent))
            .collect();
        Ok(Some(parents))
    }

    #[cfg(feature = "net")]
    fn spawn_filter_bitmaps(
        &self,
        filters: &RequestFilters,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<Vec<(usize, FilterBitmapTask)>, Status> {
        let deadline = self.fanout_deadline();
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if mask.is_some_and(|m| m.skipped[shard]) || self.shard_lost(shard) {
                continue;
            }
            let request = crate::pb::FilterBitmapRequest {
                visibility: self.document_visibility.clone(),
                geo_filters: filters.geo.clone(),
                filter: Self::shard_filter_tree(filters, mask, shard),
            };
            let mut client = self.node_client(node)?;
            let asked = self.shard_call(shard, deadline);
            let task = tokio::spawn(async move {
                let started = std::time::Instant::now();
                let what = format!("the filter bitmap of shard {shard}");
                let call = client.resolve_filter_bitmap(request);
                let answer = asked.answer(&what, call).await;
                (started.elapsed(), answer)
            });
            tasks.push((shard, task));
        }
        Ok(tasks)
    }
}

/// Validate one shard's packed bitmap; `None` when the shard holds no labels.
#[cfg(feature = "net")]
fn checked_label_bitmap(
    response: crate::pb::MembershipBitmapResponse,
) -> Result<Option<turbovec_grpc::proto::LabelBitmap>, Status> {
    if response.label_count == 0 {
        if !response.bits.is_empty() {
            return Err(Status::internal(
                "shard answered an empty filter bitmap with payload bytes",
            ));
        }
        return Ok(None);
    }
    let expected_bytes = usize::try_from(response.label_count.div_ceil(8))
        .map_err(|_| Status::internal("shard filter bitmap length does not fit this process"))?;
    if response.bits.len() != expected_bytes {
        return Err(Status::internal(format!(
            "shard answered {} filter bitmap bytes for {} labels; expected {expected_bytes}",
            response.bits.len(),
            response.label_count
        )));
    }
    response
        .base_label
        .checked_add(response.label_count)
        .ok_or_else(|| Status::internal("shard filter bitmap label range overflows u64"))?;
    Ok(Some(turbovec_grpc::proto::LabelBitmap {
        base_label: response.base_label,
        label_count: response.label_count,
        bits: response.bits,
    }))
}

/// Order the bitmaps by base label and refuse overlapping label ranges.
#[cfg(feature = "net")]
fn refuse_overlapping_bitmaps(
    bitmaps: &mut [turbovec_grpc::proto::LabelBitmap],
) -> Result<(), Status> {
    bitmaps.sort_unstable_by_key(|bitmap| bitmap.base_label);
    for pair in bitmaps.windows(2) {
        let previous_end = pair[0]
            .base_label
            .checked_add(pair[0].label_count)
            .expect("bitmap range was validated above");
        if pair[1].base_label < previous_end {
            return Err(Status::internal(
                "product shard filter bitmap label ranges overlap",
            ));
        }
    }
    Ok(())
}

#[cfg(feature = "net")]
type FilterBitmapTask = ProductTask<crate::pb::FilterBitmapResponse>;

/// One call to one product shard, with the time its answer took.
#[cfg(feature = "net")]
type ProductTask<T> = tokio::task::JoinHandle<(Duration, Result<T, Status>)>;
