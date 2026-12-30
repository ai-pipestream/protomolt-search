//! Parent grouping and the public collapsed streaming search entrypoint.

use super::stream_search::{
    arrived_identity, check_held_identities, check_identity_count, identity_bytes,
};
use super::*;
use crate::pb::DocumentIdentity;

impl CoordinatorServiceImpl {
    /// Parent-collapsed streaming search (`k` distinct parent documents).
    /// Shards emit parent-tagged chunks; the coordinator tracks each parent's
    /// best chunk score, pushes `floor_seed(kth_parent)` across streams, and
    /// retains every chunk at or above the final floor across shard boundaries.
    pub async fn fanout_stream_search_collapse(
        &self,
        request_id: &str,
        vector: &[f32],
        k: u32,
        filters: &RequestFilters,
    ) -> Result<CollapseStreamResult, Status> {
        let result = self
            .run_stream_query(super::stream_run::StreamQuery {
                request_id,
                vector,
                k,
                initial_floor: None,
                filters,
                collect: super::stream_run::Collect::Parents,
            })
            .await?;
        Ok(CollapseStreamResult {
            hits: result.hits,
            groups: result.groups,
            chunk_floor: result.chunk_floor,
            summaries: result.summaries,
            floors_sent: result.floors_sent,
            shards_floor_pruned: result.shards_floor_pruned,
            parents_colocated: result.parents_colocated,
        })
    }
}

/// A chunk a collection holds, with the imported identity it arrived with,
/// if any.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct HeldChunk {
    pub(super) shard: u32,
    pub(super) id: u64,
    pub(super) score: f32,
    pub(super) parent: u64,
    pub(super) identity: Option<Box<DocumentIdentity>>,
}

impl HeldChunk {
    fn ranks_before(&self, other: &Self) -> bool {
        self.score > other.score || (self.score == other.score && self.id < other.id)
    }

    fn row(&self) -> MergedHit {
        MergedHit {
            shard: self.shard,
            vector_id: self.id,
            score: self.score,
        }
    }

    fn hit(&self) -> ScoredHit {
        ScoredHit {
            identity: self.identity.as_deref().cloned(),
            vector_id: self.id,
            score: self.score,
            parent_id: self.parent,
            rerank_candidate: None,
            ..Default::default()
        }
    }
}

/// The chunks held of one parent; there is at least one.
struct ParentAgg {
    chunks: Vec<HeldChunk>,
    /// Where the best chunk is in `chunks`.
    best: usize,
}

impl ParentAgg {
    fn of(chunk: HeldChunk) -> Self {
        Self {
            chunks: vec![chunk],
            best: 0,
        }
    }

    fn best(&self) -> &HeldChunk {
        &self.chunks[self.best]
    }

    fn add(&mut self, chunk: HeldChunk) {
        if chunk.ranks_before(self.best()) {
            self.best = self.chunks.len();
        }
        self.chunks.push(chunk);
    }

    /// Take the chunks of `shard` out; `None` when none are left.
    fn without(self, shard: u32, taken: &mut Vec<HeldChunk>) -> Option<Self> {
        let (gone, left): (Vec<_>, Vec<_>) = self
            .chunks
            .into_iter()
            .partition(|chunk| chunk.shard == shard);
        taken.extend(gone);
        let mut left = left.into_iter();
        let mut agg = Self::of(left.next()?);
        left.for_each(|chunk| agg.add(chunk));
        Some(agg)
    }
}

pub(super) struct ParentCollector {
    parents: HashMap<u64, ParentAgg>,
    seen: std::collections::HashSet<(u32, u64)>,
    kth: f32,
    /// Whether every batch carries one identity per chunk.
    inline_identities: bool,
    identity_bytes: usize,
}

impl ParentCollector {
    pub(super) fn new(k: u32, inline_identities: bool) -> Self {
        Self {
            parents: HashMap::new(),
            seen: std::collections::HashSet::with_capacity(k as usize * 2),
            kth: f32::NEG_INFINITY,
            inline_identities,
            identity_bytes: 0,
        }
    }

    /// The encoded bytes of the identities held.
    pub(super) fn identity_bytes(&self) -> usize {
        self.identity_bytes
    }

    pub(super) fn is_full(&self, k: u32) -> bool {
        self.parents.len() >= k as usize
    }

    pub(super) fn batch(
        &mut self,
        shard: usize,
        batch: crate::pb::StreamSearchBatch,
        k: u32,
    ) -> Result<super::stream_run::BatchUpdate, Status> {
        let bytes = &batch.hits;
        if !bytes.len().is_multiple_of(20) {
            return Err(Status::internal(format!(
                "shard {shard} sent a misaligned collapse batch of {} bytes",
                bytes.len()
            )));
        }
        check_identity_count(shard, &batch, bytes.len() / 20, self.inline_identities)?;
        let mut identities = batch.identities.into_iter();
        let mut dirty = false;
        for rec in bytes.as_chunks::<20>().0 {
            let identity = identities.next();
            let identity = identity.filter(|identity| !identity.document_key.is_empty());
            dirty |= self.insert(HeldChunk {
                shard: shard as u32,
                id: u64::from_le_bytes(rec[..8].try_into().expect("8-byte id")),
                score: f32::from_le_bytes(rec[8..12].try_into().expect("4-byte score")),
                parent: u64::from_le_bytes(rec[12..20].try_into().expect("8-byte parent")),
                identity: identity.map(Box::new),
            })?;
        }
        check_held_identities(self.identity_bytes)?;
        let full = self.is_full(k);
        let mut raised = None;
        if full && dirty {
            let mut bests: Vec<f32> = self.parents.values().map(|a| a.best().score).collect();
            let idx = k as usize - 1;
            let new_kth = *bests.select_nth_unstable_by(idx, |a, b| b.total_cmp(a)).1;
            if new_kth > self.kth {
                self.kth = new_kth;
                raised = Some(self.kth);
            }
        }
        Ok(super::stream_run::BatchUpdate { full, kth: raised })
    }

    /// Take a chunk in when it is new; returns whether it may move the k-th
    /// parent: a new parent, or a parent's best raised past the k-th.
    fn insert(&mut self, chunk: HeldChunk) -> Result<bool, Status> {
        if !self.seen.insert((chunk.shard, chunk.id)) {
            return Ok(false);
        }
        self.identity_bytes += arrived_identity(&chunk.row(), chunk.identity.as_deref())?;
        Ok(match self.parents.entry(chunk.parent) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(ParentAgg::of(chunk));
                true
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let agg = entry.get_mut();
                let raised = chunk.score > agg.best().score && chunk.score > self.kth;
                agg.add(chunk);
                raised
            }
        })
    }

    /// How many parents score at least `floor`.
    pub(super) fn hits_from(&self, floor: f32) -> usize {
        let from = self
            .parents
            .values()
            .filter(|agg| agg.best().score >= floor);
        from.count()
    }

    /// Take every chunk of `shard` out of the collection and forget which
    /// of its chunks were seen: another copy of the shard numbers its rows
    /// on its own. The k-th parent stays a bound the floor already shared.
    pub(super) fn take_shard(&mut self, shard: usize) -> Vec<HeldChunk> {
        let shard = shard as u32;
        let mut taken = Vec::new();
        let parents = std::mem::take(&mut self.parents).into_iter();
        self.parents = parents
            .filter_map(|(parent, agg)| Some((parent, agg.without(shard, &mut taken)?)))
            .collect();
        self.seen.retain(|(of, _)| *of != shard);
        let gone = taken
            .iter()
            .map(|chunk| identity_bytes(chunk.identity.as_deref()));
        self.identity_bytes -= gone.sum::<usize>();
        taken
    }

    /// Put back chunks [`Self::take_shard`] took.
    pub(super) fn restore(&mut self, chunks: Vec<HeldChunk>) -> Result<(), Status> {
        for chunk in chunks {
            self.insert(chunk)?;
        }
        check_held_identities(self.identity_bytes)
    }

    /// The top parents, each with its chunks down to the chunk floor.
    pub(super) fn finish(self, k: u32) -> ParentsCollected {
        let mut ranked: Vec<ParentAgg> = self.parents.into_values().collect();
        ranked.sort_by(|a, b| {
            let (a, b) = (a.best(), b.best());
            b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id))
        });
        let chunk_floor = if ranked.len() >= k as usize {
            ranked[k as usize - 1].best().score.next_down()
        } else {
            f32::NEG_INFINITY
        };
        ranked.truncate(k as usize);
        let groups = ranked.into_iter().map(|agg| {
            let mut chunks = agg.chunks;
            chunks.retain(|chunk| chunk.score >= chunk_floor);
            chunks.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
            chunks
        });
        ParentsCollected {
            groups: groups.collect(),
            chunk_floor,
        }
    }
}

/// The parents of a finished collapse, best first.
pub(super) struct ParentsCollected {
    /// Per parent, its listed chunks, best first; there is at least one.
    pub(super) groups: Vec<Vec<HeldChunk>>,
    pub(super) chunk_floor: f32,
}

impl ParentsCollected {
    /// The best chunk of each parent: as rows, and as the answer's hits.
    pub(super) fn hits(&self) -> (Vec<MergedHit>, Vec<ScoredHit>) {
        let best = self.groups.iter().map(|chunks| &chunks[0]);
        best.map(|chunk| (chunk.row(), chunk.hit())).unzip()
    }

    pub(super) fn into_groups(self) -> Vec<ParentGroup> {
        let groups = self.groups.into_iter().map(|chunks| ParentGroup {
            parent_id: chunks[0].parent,
            chunks: chunks.iter().map(HeldChunk::hit).collect(),
        });
        groups.collect()
    }
}
