//! The baseline half of a split: the children's ranges and slots, their
//! images built from the source's WAL, and their placement here.

use std::path::Path;
use std::sync::atomic::Ordering;

use tonic::Request;

use crate::pb::node_service_server::NodeService;
use crate::pb::{ClusterPlan, HealthRequest, PlacementAction};
use crate::replication::{LiveChild, LiveReshardState};
use crate::reshard::{ChildImage, StableReshardOutput};

use super::super::{NodeAgent, PlacedShard, ServedShard, SplitChild, SplitState};
use super::{Split, SplitSource};

impl NodeAgent {
    /// The id range of every shard served on this node, each from its
    /// own health: the plan's record of a shard is as old as its last
    /// report, and a shard placed since has none.
    async fn served_slot_ranges(&self) -> Result<Vec<(String, u64, Option<u64>)>, String> {
        let served: Vec<ServedShard> = self.shards().values().map(ServedShard::snapshot).collect();
        let mut ranges = Vec::with_capacity(served.len());
        for shard in served {
            let health = NodeService::health(&shard.node, Request::new(HealthRequest {}))
                .await
                .map_err(|e| format!("health of shard {:?}: {e}", shard.shard_id))?
                .into_inner();
            ranges.push((shard.shard_id, health.slot_offset, health.slot_limit));
        }
        Ok(ranges)
    }

    /// Two children halving the source's hash range, on the id ranges the
    /// control plane reserved for this split when it queued it, so two
    /// splits never share a range. Each child's limit is where the next
    /// range starts, and no shard can grow past its own limit. The split
    /// is refused when the action reserves no ranges, when a shard served
    /// here states no limit, or when a reserved range would hold fewer
    /// ids than the source has rows or overlaps a shard served here.
    pub(super) async fn plan_split_children(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
        rows: u64,
    ) -> Result<Vec<SplitChild>, String> {
        let refused = |why: String| format!("split of {:?} refused: {why}", action.shard_id);
        let [first, second] = action.child_slot_ranges.as_slice() else {
            return Err(refused(format!(
                "the action reserves {} child id range(s), not two",
                action.child_slot_ranges.len()
            )));
        };
        for range in [first, second] {
            if range.slot_limit.saturating_sub(range.slot_offset) < rows {
                return Err(refused(format!(
                    "the reserved range {}..{} holds fewer ids than the source's {rows} rows",
                    range.slot_offset, range.slot_limit
                )));
            }
        }
        let served = self.served_slot_ranges().await?;
        if let Some((shard_id, _, _)) = served.iter().find(|(_, _, limit)| limit.is_none()) {
            return Err(refused(format!(
                "shard {shard_id:?} states no slot limit, so its ids could grow into the \
                 children's ranges; give every shard a slot_limit first"
            )));
        }
        let mid = action.hash_lo + (action.hash_hi - action.hash_lo) / 2;
        let children = vec![
            SplitChild {
                shard_id: format!("{}-0", action.shard_id),
                hash_lo: action.hash_lo,
                hash_hi: mid,
                slot_offset: first.slot_offset,
                slot_limit: first.slot_limit,
            },
            SplitChild {
                shard_id: format!("{}-1", action.shard_id),
                hash_lo: mid + 1,
                hash_hi: action.hash_hi,
                slot_offset: second.slot_offset,
                slot_limit: second.slot_limit,
            },
        ];
        let mut names: Vec<(String, u64, Option<u64>)> = served
            .into_iter()
            .map(|(shard_id, offset, limit)| (format!("shard {shard_id:?}"), offset, limit))
            .collect();
        names.extend(children.iter().map(|child| {
            (
                format!("split child {:?}", child.shard_id),
                child.slot_offset,
                Some(child.slot_limit),
            )
        }));
        let ranges: Vec<crate::slot_range::StatedRange<'_>> = names
            .iter()
            .map(
                |(shard, slot_offset, slot_limit)| crate::slot_range::StatedRange {
                    shard,
                    slot_offset: *slot_offset,
                    slot_limit: *slot_limit,
                },
            )
            .collect();
        crate::slot_range::check_disjoint(&ranges).map_err(refused)?;
        for child in &children {
            let served = self.shards().contains_key(&child.shard_id);
            if served || plan.replicas.iter().any(|r| r.shard_id == child.shard_id) {
                return Err(format!(
                    "split child shard id {:?} already exists",
                    child.shard_id
                ));
            }
        }
        Ok(children)
    }

    /// Build the children's baseline images from the source's WAL, place
    /// them here, and record the live cursor at the build's cutoff.
    pub(super) async fn build_split_children(&self, split: &mut Split<'_>) -> Result<(), String> {
        let work = split.dir.join("build");
        let _ = std::fs::remove_dir_all(&work);
        let built = self
            .build_split_images(&split.state, &split.source, &work)
            .await?;
        let cutoff = *built
            .source_cutoffs
            .first()
            .ok_or_else(|| "the split reported no source cutoff".to_string())?;
        // The log can name a calibration that the source has lost to a restart.
        // A child scores as its source does, so it starts without one then.
        let source = super::node_health(&split.source.addr).await?;
        if source.scoring_fingerprint.is_empty() {
            for image in &built.images.children {
                image.remove_empty_vector_image()?;
            }
        }
        let mut live_children = Vec::with_capacity(split.state.children.len());
        for (child, image) in split.state.children.iter().zip(&built.images.children) {
            let target_generation = split.action.target_generation;
            live_children.push(
                self.place_split_child(child, image, target_generation)
                    .await?,
            );
        }
        let _ = std::fs::remove_dir_all(&work);
        let topology = split.plan.topology_generation;
        split.state.live = Some(LiveReshardState {
            source: split.source.addr.clone(),
            source_hash_lo: split.action.hash_lo,
            source_hash_hi: split.action.hash_hi,
            source_wal_generation: cutoff.generation,
            source_clock: cutoff.high_watermark,
            old_topology_generation: topology,
            new_topology_generation: topology.saturating_add(1),
            children: live_children,
        });
        split.state.built = true;
        split.save()?;
        self.inner.stats.installs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// The ranged stable split of the source's newest generation, on a
    /// blocking thread with the node's analysis backend.
    async fn build_split_images(
        &self,
        state: &SplitState,
        source: &SplitSource,
        work: &Path,
    ) -> Result<StableReshardOutput, String> {
        let ranges: Vec<(u64, u64)> = state
            .children
            .iter()
            .map(|child| (child.hash_lo, child.hash_hi))
            .collect();
        let offsets: Vec<u64> = state
            .children
            .iter()
            .map(|child| child.slot_offset)
            .collect();
        let generation = crate::reshard::resolve_gen(&crate::wal::wal_dir(&source.index))?;
        let template = &self.inner.config.template;
        let analysis_addr = template.analysis_addr.clone().ok_or_else(|| {
            "the node has no analysis backend; a split rebuilds the children's postings".to_string()
        })?;
        let bm25_fields = template.bm25_fields.clone();
        let handle = tokio::runtime::Handle::current();
        let build_dir = work.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let mut analyze = move |docs: &[(
                &str,
                Option<&crate::pb::AnalysisSpec>,
                crate::analyzer::SessionLayers,
            )]| {
                handle
                    .block_on(crate::analyzer::analyze_batch_streams(
                        &analysis_addr,
                        docs,
                        1,
                    ))
                    .map_err(|error| error.to_string())
            };
            crate::reshard::split_stable_logs_ranged(
                &[generation],
                &ranges,
                &build_dir,
                &offsets,
                false,
                (!bm25_fields.is_empty()).then_some(bm25_fields.as_slice()),
                &mut analyze,
            )
        })
        .await
        .map_err(|e| format!("split build task: {e}"))?
    }

    /// Move one child's built catalog into its shard directory and serve it.
    async fn place_split_child(
        &self,
        child: &SplitChild,
        image: &ChildImage,
        target_generation: u64,
    ) -> Result<LiveChild, String> {
        let dir = self.shard_dir(&child.shard_id)?;
        std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
        let target = dir.join("shard");
        // An empty child carries only its empty provider image, which the
        // node adopts as its tail with the parent's calibration.
        if image.vector_path.exists() {
            std::fs::rename(&image.vector_path, &target).map_err(|e| {
                format!(
                    "move image {} to {}: {e}",
                    image.vector_path.display(),
                    target.display()
                )
            })?;
        }
        let built = crate::node::segments_root(&image.vector_path);
        let placed = crate::node::segments_root(&target);
        std::fs::rename(&built, &placed).map_err(|e| {
            format!(
                "move catalog {} to {}: {e}; the split builds beside the shard directory",
                built.display(),
                placed.display()
            )
        })?;
        let placed = PlacedShard {
            shard_id: child.shard_id.clone(),
            collection: self.inner.config.collection.clone(),
            slot_offset: child.slot_offset,
            slot_limit: Some(child.slot_limit),
            hash_lo: child.hash_lo,
            hash_hi: child.hash_hi,
            source_generation: target_generation,
            installed: true,
            ..Default::default()
        };
        let addr = self.serve_placed(placed).await?;
        Ok(LiveChild {
            addr,
            replica: None,
            hash_lo: child.hash_lo,
            hash_hi: child.hash_hi,
            slot_offset: child.slot_offset,
            base_vectors: image.num_vectors,
            base_document_slots: image.num_documents,
            applied_vectors: 0,
            applied_documents: 0,
        })
    }
}
