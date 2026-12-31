//! Plain chunked scans: one query, or a batch sharing kernel passes.

use std::cell::RefCell;

use super::groups::KernelGroup;
use super::*;
use crate::vector::{VectorStreamBatch, VectorStreamControl};

/// Scan the index for the query's top-`k` in chunks, adopting external floors
/// between chunks and publishing the local k-th best once the heap fills.
pub fn chunked_topk(
    scan: ChunkedScan<'_>,
    keep_ties: bool,
    ext: &mut dyn FnMut() -> Option<f32>,
    pub_floor: &mut dyn FnMut(f32) -> bool,
) -> (Vec<ChunkHit>, ScanStats) {
    let q = [BatchQuery {
        vector: scan.query,
        k: scan.k,
        keep_ties,
        allow: scan.allow,
        enumerate_max_rows: None,
        controls: Default::default(),
        patience: None,
        floor_prune: None,
        prune_floor: None,
        opportunistic_hops: None,
    }];
    let answer = chunked_topk_batch(
        scan.index,
        &q,
        scan.chunk_blocks,
        &mut |_| ext(),
        &mut |_, f| pub_floor(f),
    )
    .pop()
    .expect("one query in, one result out");
    (answer.hits, answer.stats)
}

/// Scan `index` for several queries' top-k in one streaming pass per mask
/// group: the provider packs the mask and rotates queries once, streaming
/// `chunk_blocks` windows and polling live floor updates between chunks.
pub fn chunked_topk_batch(
    index: &VectorIndex,
    queries: &[BatchQuery<'_>],
    chunk_blocks: usize,
    ext: &mut dyn FnMut(usize) -> Option<f32>,
    pub_floor: &mut dyn FnMut(usize, f32) -> bool,
) -> Vec<BatchAnswer> {
    chunked_topk_batch_observed(index, queries, chunk_blocks, ext, pub_floor, &mut |_| {})
}

/// [`chunked_topk_batch`] with an observer invoked once per active chunk pass.
pub fn chunked_topk_batch_observed(
    index: &VectorIndex,
    queries: &[BatchQuery<'_>],
    chunk_blocks: usize,
    ext: &mut dyn FnMut(usize) -> Option<f32>,
    pub_floor: &mut dyn FnMut(usize, f32) -> bool,
    observe: &mut dyn FnMut(ScanPass),
) -> Vec<BatchAnswer> {
    let n = index.len();
    let max_k = queries.iter().map(|q| q.k).max().unwrap_or(0);
    if n == 0 || queries.is_empty() || max_k == 0 {
        return vec![BatchAnswer::default(); queries.len()];
    }
    for q in queries {
        if let Some(a) = q.allow {
            assert_eq!(a.len(), n, "an allowlist must cover every slot");
        }
    }
    let exhaustive = index
        .descriptor()
        .capabilities
        .contains(&VectorCapability::ExhaustiveCompletion);
    if exhaustive && !queries.iter().any(|q| q.controls.staged) {
        return scanned_batch(index, queries, chunk_blocks, ext, pub_floor, observe);
    }
    let mut out = vec![BatchAnswer::default(); queries.len()];
    let (mut scan_idx, mut scan_q) = (Vec::new(), Vec::new());
    for (qi, q) in queries.iter().enumerate() {
        if !exhaustive || q.controls.staged {
            out[qi] = searched_one(index, q, ext(qi), observe, |f| pub_floor(qi, f));
        } else {
            scan_idx.push(qi);
            scan_q.push(*q);
        }
    }
    if !scan_q.is_empty() {
        let res = scanned_batch(
            index,
            &scan_q,
            chunk_blocks,
            &mut |i| ext(scan_idx[i]),
            &mut |i, f| pub_floor(scan_idx[i], f),
            observe,
        );
        for (qi, r) in scan_idx.into_iter().zip(res) {
            out[qi] = r;
        }
    }
    out
}

fn scanned_batch(
    index: &VectorIndex,
    queries: &[BatchQuery<'_>],
    chunk_blocks: usize,
    external: &mut dyn FnMut(usize) -> Option<f32>,
    publish: &mut dyn FnMut(usize, f32) -> bool,
    observe: &mut dyn FnMut(ScanPass),
) -> Vec<BatchAnswer> {
    let mut cb = ScanCallbacks {
        external,
        publish,
        observe,
    };
    let state = RefCell::new(BatchState::new(index, queries, chunk_blocks));
    let (n, num_chunks, cs) = {
        let s = state.borrow();
        (s.n, s.num_chunks, s.chunk_size)
    };
    let kr = if cs.is_multiple_of(64) { cs } else { 64 };
    for group in &KernelGroup::partition(queries) {
        if group.allow.is_some_and(|m| !m.any_in(0, n)) {
            let mut st = state.borrow_mut();
            st.seeded_chunk = None;
            for c in 0..num_chunks {
                st.ensure_seeded(group, c, cb.external);
            }
            continue;
        }
        let windows = kernel_windows(index, group.allow, kr);
        let initial = state.borrow_mut().start_group(group, cb.external);
        let mut options = VectorSearchOptions::new().with_initial_threshold(initial);
        options.allow = group.allow;
        let mut win_idx = 0usize;
        index
            .try_search_streaming_chunked_controlled(
                &group.flat,
                options,
                kr,
                |batch| state.borrow_mut().on_batch(group, batch),
                || {
                    let done = windows.get(win_idx).map_or(n, |&(s, _)| s);
                    win_idx = win_idx.saturating_add(1);
                    state.borrow_mut().on_control(group, done, &mut cb)
                },
            )
            .unwrap_or_else(|e| panic!("vector backend streaming scan failed: {e}"));
        state.borrow_mut().retire_up_to(group, n, &mut cb);
    }
    state.into_inner().finish(index)
}

pub(crate) fn chunk_rows_streamed(
    allow: Option<Mask<'_>>,
    start: usize,
    end: usize,
) -> Option<usize> {
    match allow {
        None | Some(Mask::All(_)) => Some(end - start),
        Some(mask) if !mask.any_in(start, end) => None,
        Some(mask) => {
            let (mut rows, mut block) = (0, start);
            while block < end {
                let next = (block + BLOCK_VECTORS).min(end);
                if mask.any_in(block, next) {
                    rows += next - block;
                }
                block = next;
            }
            (rows > 0).then_some(rows)
        }
    }
}

fn kernel_windows(
    index: &VectorIndex,
    allow: Option<Mask<'_>>,
    step: usize,
) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    for (base, rows) in index.vector_rows() {
        if rows == 0 || allow.is_some_and(|m| !m.any_in(base, base + rows)) {
            continue;
        }
        let mut local = 0;
        while local < rows {
            let end = (local + step).min(rows);
            out.push((base + local, base + end));
            local = end;
        }
    }
    out
}

struct ScanCallbacks<'a> {
    external: &'a mut dyn FnMut(usize) -> Option<f32>,
    publish: &'a mut dyn FnMut(usize, f32) -> bool,
    observe: &'a mut dyn FnMut(ScanPass),
}

struct BatchState<'a, 'q> {
    queries: &'a [BatchQuery<'q>],
    n: usize,
    chunk_size: usize,
    num_chunks: usize,
    row_bytes: u64,
    heaps: Vec<Vec<ChunkHit>>,
    spares: Vec<Vec<ChunkHit>>,
    out: Vec<BatchAnswer>,
    floors: Vec<f32>,
    next_retire: usize,
    seeded_chunk: Option<usize>,
    raised_floor: f32,
    started: std::time::Instant,
    current: Vec<Vec<ChunkHit>>,
    deferred: Vec<Vec<ChunkHit>>,
}

impl<'a, 'q> BatchState<'a, 'q> {
    fn new(index: &VectorIndex, queries: &'a [BatchQuery<'q>], chunk_blocks: usize) -> Self {
        let (n, chunk_size) = (index.len(), chunk_blocks.max(1) * BLOCK_VECTORS);
        Self {
            queries,
            n,
            chunk_size,
            num_chunks: n.div_ceil(chunk_size),
            row_bytes: index_row_bytes(index),
            heaps: queries.iter().map(|q| Vec::with_capacity(q.k)).collect(),
            spares: vec![Vec::new(); queries.len()],
            out: vec![BatchAnswer::default(); queries.len()],
            floors: queries
                .iter()
                .map(|q| q.prune_floor.unwrap_or(f32::NEG_INFINITY))
                .collect(),
            next_retire: 0,
            seeded_chunk: None,
            raised_floor: f32::NEG_INFINITY,
            started: std::time::Instant::now(),
            current: Vec::new(),
            deferred: Vec::new(),
        }
    }

    fn start_group(
        &mut self,
        g: &KernelGroup<'_>,
        ext: &mut dyn FnMut(usize) -> Option<f32>,
    ) -> f32 {
        (self.next_retire, self.seeded_chunk) = (0, None);
        self.current = vec![Vec::new(); g.members.len()];
        self.deferred = vec![Vec::new(); g.members.len()];
        self.raised_floor = self.ensure_seeded(g, 0, ext);
        self.raised_floor
    }

    fn ensure_seeded(
        &mut self,
        g: &KernelGroup<'_>,
        c: usize,
        ext: &mut dyn FnMut(usize) -> Option<f32>,
    ) -> f32 {
        if self.seeded_chunk != Some(c) {
            for &qi in &g.members {
                let mut floor = self.floors[qi];
                if let Some(f) = ext(qi).filter(|f| !f.is_nan()) {
                    floor = floor.max(f);
                    if f != f32::NEG_INFINITY {
                        self.out[qi].stats.floor_updates_applied += 1;
                    }
                }
                let k = self.queries[qi].k;
                if k > 0 && self.heaps[qi].len() >= k {
                    floor = floor.max(self.heaps[qi][k - 1].score);
                }
                self.floors[qi] = floor;
            }
            self.started = std::time::Instant::now();
            self.seeded_chunk = Some(c);
        }
        g.members
            .iter()
            .map(|&qi| self.floors[qi])
            .fold(f32::INFINITY, f32::min)
    }

    fn on_control(
        &mut self,
        g: &KernelGroup<'_>,
        done: usize,
        cb: &mut ScanCallbacks<'_>,
    ) -> VectorStreamControl {
        self.retire_up_to(g, done, cb);
        if self.next_retire < self.num_chunks {
            let floor = self.ensure_seeded(g, self.next_retire, cb.external);
            if floor > self.raised_floor {
                self.raised_floor = floor;
                return VectorStreamControl::RaiseFloor(floor);
            }
        }
        VectorStreamControl::Continue
    }

    fn on_batch(&mut self, g: &KernelGroup<'_>, b: &VectorStreamBatch<'_>) -> VectorStreamControl {
        let local = b.query_index;
        let qi = g.members[local];
        if self.queries[qi].k == 0 {
            return VectorStreamControl::Continue;
        }
        let c_end = ((self.next_retire + 1) * self.chunk_size).min(self.n);
        let floor = self.floors[qi];
        for (&score, &slot) in b.scores.iter().zip(b.slots) {
            if slot < 0 {
                continue;
            }
            let hit = ChunkHit {
                slot: slot as u32,
                score,
            };
            if (slot as usize) < c_end {
                if score >= floor {
                    self.current[local].push(hit);
                }
            } else {
                self.deferred[local].push(hit);
            }
        }
        VectorStreamControl::Continue
    }

    fn retire_up_to(&mut self, g: &KernelGroup<'_>, completed: usize, cb: &mut ScanCallbacks<'_>) {
        while self.next_retire < self.num_chunks {
            let c = self.next_retire;
            let c_start = c * self.chunk_size;
            let c_end = (c_start + self.chunk_size).min(self.n);
            if c_end > completed {
                break;
            }
            self.ensure_seeded(g, c, cb.external);
            if let Some(rows) = chunk_rows_streamed(g.allow, c_start, c_end) {
                let pass = ScanPass {
                    bytes: rows as u64 * self.row_bytes,
                    nanos: u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                };
                (cb.observe)(pass);
                let limit = c_end as u32;
                for (local, &qi) in g.members.iter().enumerate() {
                    let floor = self.floors[qi];
                    let cur = &mut self.current[local];
                    self.deferred[local].retain(|&hit| {
                        let take = hit.slot < limit;
                        if take && hit.score >= floor {
                            cur.push(hit);
                        }
                        !take
                    });
                    let q = &self.queries[qi];
                    let stats = &mut self.out[qi].stats;
                    stats.chunk_calls += 1;
                    stats.bytes_scanned += pass.bytes;
                    stats.scan_nanos += pass.nanos;
                    if q.k > 0 {
                        stats.candidates_collected += cur.len() as u64;
                        let (heap, sp) = (&mut self.heaps[qi], &mut self.spares[qi]);
                        merge_chunk_hits(heap, sp, cur, q.k, q.keep_ties);
                        if heap.len() >= q.k {
                            stats.floors_offered += 1;
                            if (cb.publish)(qi, heap[q.k - 1].score) {
                                stats.floors_published += 1;
                            }
                        }
                    }
                    cur.clear();
                }
            } else {
                self.current.iter_mut().for_each(Vec::clear);
            }
            (self.next_retire, self.seeded_chunk) = (c + 1, None);
        }
    }

    fn finish(mut self, index: &VectorIndex) -> Vec<BatchAnswer> {
        for (qi, heap) in self.heaps.into_iter().enumerate() {
            if self.queries[qi].k > 0 {
                let (total, skipped) = index.part_counts(self.queries[qi].allow);
                let p = &mut self.out[qi].stats.parts;
                (p.total, p.skipped, p.scanned) = (total, skipped, total.saturating_sub(skipped));
            }
            self.out[qi].hits = heap;
        }
        self.out
    }
}

/// Whole-index search for one non-scanning or staged query.
fn searched_one(
    index: &VectorIndex,
    query: &BatchQuery<'_>,
    floor: Option<f32>,
    observe: &mut dyn FnMut(ScanPass),
    mut publish_floor: impl FnMut(f32) -> bool,
) -> BatchAnswer {
    let mut stats = ScanStats::default();
    if query.k == 0 {
        return BatchAnswer::default();
    }
    let mut options = VectorSearchOptions::new().with_candidate_depth(query.k);
    options.allow = query.allow;
    options.enumerate_max_rows = query.enumerate_max_rows;
    options.filter_routing = query.controls.filter_routing;
    options.staged = query.controls.staged;
    if query.controls.enumerate_all {
        options.allow = Some(query.allow.unwrap_or(Mask::All(index.len())));
        options.filter_regime = Some(crate::vector::FilterRegime::Enumerate);
        options.enumerate_max_rows = None;
    }
    (options.patience, options.floor_prune) = (query.patience, query.floor_prune);
    options.prune_floor = query.prune_floor;
    options.opportunistic_hops = query.opportunistic_hops;
    options.beam = query.controls.beam;
    if let Some(floor) = floor.filter(|f| !f.is_nan() && *f != f32::NEG_INFINITY) {
        options = options.with_minimum_score(floor);
        stats.floor_updates_applied = 1;
    }
    let started = std::time::Instant::now();
    let results = index.search_with_options(query.vector, query.k, options);
    let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    observe(ScanPass { bytes: 0, nanos });
    (stats.chunk_calls, stats.scan_nanos) = (1, nanos);
    (stats.parts, stats.regimes) = (results.parts, results.regimes);
    stats.tail_enumerated_rows = results.tail_enumerated_rows;
    (stats.patience_stopped, stats.floor_pruned) = (results.patience_stopped, results.floor_pruned);
    stats.graph_rows_scored = results.graph_rows_scored;
    let mut hits: Vec<ChunkHit> = results
        .scores_for_query(0)
        .iter()
        .zip(results.indices_for_query(0))
        .filter(|(_, &slot)| slot >= 0)
        .map(|(&s, &i)| ChunkHit {
            slot: i as u32,
            score: s,
        })
        .collect();
    stats.candidates_collected = hits.len() as u64;
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.slot.cmp(&b.slot)));
    if hits.len() >= query.k {
        stats.floors_offered += 1;
        if publish_floor(hits[query.k - 1].score) {
            stats.floors_published += 1;
        }
    }
    let opportunistic = results.opportunistic_for_query(0).iter();
    BatchAnswer {
        hits,
        opportunistic: opportunistic
            .map(|&(slot, score)| ChunkHit {
                slot: slot as u32,
                score,
            })
            .collect(),
        stats,
    }
}
