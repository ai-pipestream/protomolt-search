//! Parent grouping and the public collapsed streaming search entrypoint.

use super::*;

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
                collapse: true,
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

struct ParentAgg {
    best_score: f32,
    best_id: u64,
    /// `(shard, chunk id, score)`.
    chunks: Vec<(u32, u64, f32)>,
}

impl ParentAgg {
    fn empty() -> Self {
        Self {
            best_score: f32::NEG_INFINITY,
            best_id: u64::MAX,
            chunks: Vec::new(),
        }
    }

    /// Take a chunk in; returns whether it became the parent's best.
    fn add(&mut self, shard: u32, doc: u64, score: f32) -> bool {
        self.chunks.push((shard, doc, score));
        let best = score > self.best_score || (score == self.best_score && doc < self.best_id);
        if best {
            self.best_score = score;
            self.best_id = doc;
        }
        best
    }
}

/// A chunk taken out of a collection: `(shard, chunk id, score, parent)`.
pub(super) type HeldChunk = (u32, u64, f32, u64);

pub(super) struct ParentCollector {
    parents: HashMap<u64, ParentAgg>,
    seen: std::collections::HashSet<(u32, u64)>,
    kth: f32,
}

impl ParentCollector {
    pub(super) fn new(k: u32) -> Self {
        Self {
            parents: HashMap::new(),
            seen: std::collections::HashSet::with_capacity(k as usize * 2),
            kth: f32::NEG_INFINITY,
        }
    }

    pub(super) fn is_full(&self, k: u32) -> bool {
        self.parents.len() >= k as usize
    }

    pub(super) fn batch(
        &mut self,
        shard: usize,
        bytes: &[u8],
        k: u32,
    ) -> Result<super::stream_run::BatchUpdate, Status> {
        if !bytes.len().is_multiple_of(20) {
            return Err(Status::internal(format!(
                "shard {shard} sent a misaligned collapse batch of {} bytes",
                bytes.len()
            )));
        }
        let mut dirty = false;
        for rec in bytes.as_chunks::<20>().0 {
            let doc = u64::from_le_bytes(rec[..8].try_into().expect("8-byte id"));
            let score = f32::from_le_bytes(rec[8..12].try_into().expect("4-byte score"));
            let parent = u64::from_le_bytes(rec[12..20].try_into().expect("8-byte parent"));
            dirty |= self.insert((shard as u32, doc, score, parent));
        }
        let full = self.is_full(k);
        let mut raised = None;
        if full && dirty {
            let mut bests: Vec<f32> = self.parents.values().map(|a| a.best_score).collect();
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
    fn insert(&mut self, (shard, doc, score, parent): HeldChunk) -> bool {
        if !self.seen.insert((shard, doc)) {
            return false;
        }
        let mut dirty = false;
        let agg = self.parents.entry(parent).or_insert_with(|| {
            dirty = true;
            ParentAgg::empty()
        });
        let raised = score > agg.best_score && score > self.kth;
        agg.add(shard, doc, score) && raised || dirty
    }

    /// How many parents score at least `floor`.
    pub(super) fn hits_from(&self, floor: f32) -> usize {
        let from = self.parents.values().filter(|agg| agg.best_score >= floor);
        from.count()
    }

    /// Take every chunk of `shard` out of the collection and forget which
    /// of its chunks were seen: another copy of the shard numbers its rows
    /// on its own. The k-th parent stays a bound the floor already shared.
    pub(super) fn take_shard(&mut self, shard: usize) -> Vec<HeldChunk> {
        let shard = shard as u32;
        let mut taken = Vec::new();
        self.parents.retain(|parent, agg| {
            let chunks = std::mem::take(&mut agg.chunks);
            *agg = ParentAgg::empty();
            for (of, doc, score) in chunks {
                if of == shard {
                    taken.push((of, doc, score, *parent));
                } else {
                    agg.add(of, doc, score);
                }
            }
            !agg.chunks.is_empty()
        });
        self.seen.retain(|(of, _)| *of != shard);
        taken
    }

    /// Put back chunks [`Self::take_shard`] took.
    pub(super) fn restore(&mut self, chunks: Vec<HeldChunk>) {
        for chunk in chunks {
            self.insert(chunk);
        }
    }

    /// The top parents, their chunk groups, the chunk floor, and which
    /// shard sent each chunk the collector saw.
    pub(super) fn finish(self, k: u32) -> ParentsCollected {
        let mut ranked: Vec<(u64, ParentAgg)> = self.parents.into_iter().collect();
        ranked.sort_by(|a, b| {
            b.1.best_score
                .total_cmp(&a.1.best_score)
                .then_with(|| a.1.best_id.cmp(&b.1.best_id))
        });
        let chunk_floor = if ranked.len() >= k as usize {
            ranked[k as usize - 1].1.best_score.next_down()
        } else {
            f32::NEG_INFINITY
        };
        ranked.truncate(k as usize);
        let mut hits = Vec::with_capacity(ranked.len());
        let mut groups = Vec::with_capacity(ranked.len());
        for (parent, agg) in ranked {
            hits.push(ScoredHit {
                identity: None,
                vector_id: agg.best_id,
                score: agg.best_score,
                parent_id: parent,
                rerank_candidate: None,
                ..Default::default()
            });
            let mut chunks: Vec<(u64, f32)> = agg
                .chunks
                .into_iter()
                .filter(|&(_, _, score)| score >= chunk_floor)
                .map(|(_, doc, score)| (doc, score))
                .collect();
            chunks.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            groups.push(ParentGroup {
                parent_id: parent,
                chunks: chunks
                    .into_iter()
                    .map(|(doc, score)| ScoredHit {
                        identity: None,
                        vector_id: doc,
                        score,
                        parent_id: parent,
                        rerank_candidate: None,
                        ..Default::default()
                    })
                    .collect(),
            });
        }
        (hits, groups, chunk_floor, self.seen)
    }
}

pub(super) type ParentsCollected = (
    Vec<ScoredHit>,
    Vec<ParentGroup>,
    f32,
    std::collections::HashSet<(u32, u64)>,
);
