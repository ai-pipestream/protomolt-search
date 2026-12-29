//! Product-owned collection over one clustered provider candidate stream.

use std::collections::{BinaryHeap, HashSet};

use super::*;
use crate::clustered_turbovec::ClusteredCandidate;
use crate::fusion::LegCut;

pub(super) fn require_finite(candidate: &ClusteredCandidate) -> Result<(), Status> {
    if !candidate.score.is_finite() {
        return Err(Status::internal(format!(
            "clustered TurboVec label {} has non-finite score {}",
            candidate.label, candidate.score
        )));
    }
    Ok(())
}

/// The product's only heap for one exact provider top-k. Tie-complete mode
/// retains the entire final boundary group.
struct TopKCollector {
    k: usize,
    tie_complete: bool,
    heap: BinaryHeap<StreamHeapEntry>,
    tie_candidates: Vec<MergedHit>,
    labels: HashSet<u64>,
    last_floor: f32,
}

impl TopKCollector {
    /// Admit one batch; returns the raised inclusive floor, if it rose.
    fn offer(&mut self, batch: Vec<ClusteredCandidate>) -> Result<Option<f32>, Status> {
        for candidate in batch {
            require_finite(&candidate)?;
            if !self.labels.insert(candidate.label) {
                return Err(Status::failed_precondition(format!(
                    "clustered TurboVec emitted duplicate stable label {}",
                    candidate.label
                )));
            }
            let entry = StreamHeapEntry(MergedHit {
                vector_id: candidate.label,
                shard: 0,
                score: candidate.score,
            });
            if self.tie_complete {
                self.tie_candidates.push(entry.0);
            }
            if self.heap.len() < self.k {
                self.heap.push(entry);
            } else if cmp_hits(&entry.0, &self.heap.peek().expect("heap is full").0)
                == std::cmp::Ordering::Less
            {
                self.heap.pop();
                self.heap.push(entry);
            }
        }
        if self.heap.len() == self.k {
            let floor = self.heap.peek().expect("heap is full").0.score.next_down();
            if floor > self.last_floor {
                self.last_floor = floor;
                if self.tie_complete {
                    self.tie_candidates
                        .retain(|candidate| candidate.score >= floor);
                }
                return Ok(Some(floor));
            }
        }
        Ok(None)
    }

    fn finish(self, shards_skipped: u32) -> ClusteredVectorResult {
        let Self {
            k,
            tie_complete,
            heap,
            mut tie_candidates,
            ..
        } = self;
        let mut hits = if tie_complete {
            let boundary = heap.peek().map_or(f32::NEG_INFINITY, |entry| entry.0.score);
            tie_candidates.retain(|candidate| candidate.score >= boundary);
            tie_candidates
        } else {
            heap.into_iter().map(|entry| entry.0).collect()
        };
        hits.sort_by(cmp_hits);
        if !tie_complete {
            hits.truncate(k);
        }
        ClusteredVectorResult {
            hits: hits
                .into_iter()
                .map(|hit| (hit.vector_id, hit.score))
                .collect(),
            shards_skipped,
        }
    }
}

/// One local top-k heap per product shard over a single provider stream.
struct LocalLegs {
    cut: LegCut,
    heaps: Vec<BinaryHeap<StreamHeapEntry>>,
    /// Per shard, the rows outside its heap that tie the heap's last one,
    /// when `cut` keeps ties. One row more than it allows is held: a better
    /// row may still end the tie, so only a finished leg is refused.
    tied: Vec<Vec<MergedHit>>,
    active: HashSet<u32>,
    labels: HashSet<u64>,
    last_floor: f32,
}

impl LocalLegs {
    /// Admit one batch; returns the raised inclusive floor, if it rose.
    fn offer(
        &mut self,
        ranges: &[ProductLabelRange],
        batch: Vec<ClusteredCandidate>,
    ) -> Result<Option<f32>, Status> {
        let Self {
            cut,
            heaps,
            tied,
            active,
            ..
        } = self;
        let k = cut.k;
        for candidate in batch {
            require_finite(&candidate)?;
            if !self.labels.insert(candidate.label) {
                return Err(Status::failed_precondition(format!(
                    "clustered TurboVec emitted duplicate stable label {}",
                    candidate.label
                )));
            }
            let shard = CoordinatorServiceImpl::product_owner(ranges, candidate.label)? as usize;
            let entry = StreamHeapEntry(MergedHit {
                vector_id: candidate.label,
                shard: shard as u32,
                score: candidate.score,
            });
            heaps[shard].push(entry);
            if heaps[shard].len() <= k {
                continue;
            }
            let out = heaps[shard].pop().expect("local heap is over full").0;
            let Some(max_ties) = cut.max_ties else {
                continue;
            };
            let last = heaps[shard].peek().expect("local heap is full").0.score;
            if tied[shard].first().is_some_and(|row| row.score != last) {
                tied[shard].clear();
            }
            if out.score == last && tied[shard].len() <= max_ties {
                tied[shard].push(out);
            }
        }
        if !active.is_empty() && active.iter().all(|&shard| heaps[shard as usize].len() == k) {
            let floor = active
                .iter()
                .map(|&shard| {
                    heaps[shard as usize]
                        .peek()
                        .expect("active local heap is full")
                        .0
                        .score
                })
                .min_by(f32::total_cmp)
                .expect("active set is non-empty")
                .next_down();
            if floor > self.last_floor {
                self.last_floor = floor;
                return Ok(Some(floor));
            }
        }
        Ok(None)
    }

    fn finish(self) -> Result<Vec<Vec<(u64, f64)>>, Status> {
        let mut result = vec![Vec::new(); self.heaps.len()];
        for (shard, (heap, tied)) in self.heaps.into_iter().zip(self.tied).enumerate() {
            let mut hits: Vec<MergedHit> = heap.into_iter().map(|entry| entry.0).collect();
            hits.extend(tied);
            self.cut.check("vector", hits.len())?;
            hits.sort_by(cmp_hits);
            result[shard] = hits
                .into_iter()
                .map(|hit| (hit.vector_id, f64::from(hit.score)))
                .collect();
        }
        Ok(result)
    }
}

impl CoordinatorServiceImpl {
    /// Collect one exact provider top-k. The product owns the only heap and
    /// drives its inclusive live floor. Tie-complete mode retains the entire
    /// final boundary group for cascade.
    pub(in crate::coordinator) async fn clustered_vector_candidates(
        &self,
        request_id: &str,
        vector: &[f32],
        k: u32,
        initial_floor: Option<f32>,
        tie_complete: bool,
        filters: &RequestFilters,
    ) -> Result<ClusteredVectorResult, Status> {
        if k == 0 {
            return Ok(ClusteredVectorResult {
                hits: Vec::new(),
                shards_skipped: 0,
            });
        }
        let mask = self.clustered_mask(request_id, filters);
        let mut stream = self
            .open_clustered_stream(
                request_id,
                vector,
                filters,
                mask.as_ref(),
                (QueryStage::Dense, initial_floor),
            )
            .await?;
        let mut collector = TopKCollector {
            k: k as usize,
            tie_complete,
            heap: BinaryHeap::with_capacity(k as usize + 1),
            tie_candidates: Vec::new(),
            labels: HashSet::new(),
            last_floor: initial_floor.unwrap_or(f32::NEG_INFINITY),
        };
        let completion = loop {
            match stream.next_event().await? {
                ClusteredCandidateEvent::Batch(batch) => {
                    if let Some(floor) = collector.offer(batch)? {
                        stream.raise_floor(floor)?;
                    }
                }
                ClusteredCandidateEvent::Completion(completion) => break completion,
            }
        };
        if completion.emitted != collector.labels.len() as u64 {
            return Err(Status::internal(format!(
                "clustered TurboVec completion counted {} candidates but the product received {}",
                completion.emitted,
                collector.labels.len()
            )));
        }
        self.publish_progress(
            crate::pb::QueryStreamPhase::Dense,
            collector
                .heap
                .iter()
                .map(|entry| (entry.0.vector_id, entry.0.score))
                .collect(),
            completion.scoring_fingerprint.clone(),
        );
        Ok(collector.finish(mask.map_or(0, |mask| mask.skipped_count())))
    }

    /// Exact product-shard-local vector legs over one provider stream. The
    /// safe collection floor is the minimum filled local k-th score because a
    /// lower candidate cannot enter any product shard's local list.
    pub(in crate::coordinator) async fn clustered_local_vector_legs(
        &self,
        request_id: &str,
        vector: &[f32],
        cut: LegCut,
        filters: &RequestFilters,
        ranges: &[ProductLabelRange],
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<Vec<Vec<(u64, f64)>>, Status> {
        if cut.k == 0 {
            return Ok(vec![Vec::new(); self.node_addrs.len()]);
        }
        let mut stream = self
            .open_clustered_stream(
                request_id,
                vector,
                filters,
                mask,
                (QueryStage::Hybrid, None),
            )
            .await?;
        let mut legs = LocalLegs {
            cut,
            heaps: (0..self.node_addrs.len())
                .map(|_| BinaryHeap::with_capacity(cut.k + 1))
                .collect(),
            tied: vec![Vec::new(); self.node_addrs.len()],
            active: ranges
                .iter()
                .map(|range| range.shard)
                .filter(|&shard| !self.shard_lost(shard as usize))
                .collect(),
            labels: HashSet::new(),
            last_floor: f32::NEG_INFINITY,
        };
        let completion = loop {
            match stream.next_event().await? {
                ClusteredCandidateEvent::Batch(batch) => {
                    if let Some(floor) = legs.offer(ranges, batch)? {
                        stream.raise_floor(floor)?;
                    }
                }
                ClusteredCandidateEvent::Completion(completion) => break completion,
            }
        };
        if completion.emitted != legs.labels.len() as u64 {
            return Err(Status::internal(format!(
                "clustered TurboVec completion counted {} candidates but local legs received {}",
                completion.emitted,
                legs.labels.len()
            )));
        }
        legs.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Labels 0 to 9 on shard 0 and 10 to 19 on shard 1, offered in batches
    /// of three; the score says which third of its shard a label is in.
    fn legs(cut: LegCut) -> Result<Vec<Vec<(u64, f64)>>, Status> {
        let ranges = [0, 1].map(|shard| ProductLabelRange {
            shard,
            start: u64::from(shard) * 10,
            end: u64::from(shard + 1) * 10,
        });
        let mut legs = LocalLegs {
            cut,
            heaps: vec![BinaryHeap::new(), BinaryHeap::new()],
            tied: vec![Vec::new(); 2],
            active: HashSet::from([0, 1]),
            labels: HashSet::new(),
            last_floor: f32::NEG_INFINITY,
        };
        // Neither the best rows nor the lowest labels come first.
        let labels: Vec<u64> = (0..20).map(|at| at * 7 % 20).collect();
        for batch in labels.chunks(3) {
            let batch = batch.iter().map(|&label| ClusteredCandidate {
                label,
                score: [1.0, 3.0, 2.0][(label % 3) as usize],
            });
            legs.offer(&ranges, batch.collect())?;
        }
        legs.finish()
    }

    #[test]
    fn a_local_leg_keeps_or_leaves_out_the_ties_at_its_end() {
        let labels = |cut| {
            let legs = legs(cut).unwrap().into_iter();
            legs.map(|leg| leg.into_iter().map(|row| row.0).collect::<Vec<_>>())
                .collect::<Vec<_>>()
        };
        let cut = |k, max_ties| LegCut { k, max_ties };
        // Shard 0: 1 4 7 score 3, 2 5 8 score 2. Shard 1: 10 13 16 19 and
        // 11 14 17.
        assert_eq!(labels(cut(1, None)), [vec![1], vec![10]]);
        assert_eq!(
            labels(cut(1, Some(3))),
            [vec![1, 4, 7], vec![10, 13, 16, 19]]
        );
        assert_eq!(
            labels(cut(5, Some(3))),
            [vec![1, 4, 7, 2, 5, 8], vec![10, 13, 16, 19, 11, 14, 17]]
        );
        // Three rows of score 2 tie at shard 1's end before better ones come.
        let refused = legs(cut(1, Some(2))).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    }
}
