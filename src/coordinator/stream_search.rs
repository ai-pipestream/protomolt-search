//! Row top-k collection and the public streaming search entrypoint.

use super::row_hash::RowSet;
use super::*;
use crate::best_rows::{BestRows, Ranked};

impl CoordinatorServiceImpl {
    /// Execute [`Self::fanout_search`] over `NodeService.StreamSearch`. Shards
    /// emit all candidates at or above the live floor (`initial_floor` seeds the
    /// starting bound), the coordinator maintains the sole global top-`k` heap
    /// and broadcasts `floor_seed(kth)` raises, and every shard the answer
    /// counts as complete certifies its whole scan in its terminal summary.
    pub async fn fanout_stream_search(
        &self,
        request_id: &str,
        vector: &[f32],
        k: u32,
        initial_floor: Option<f32>,
        filters: &RequestFilters,
    ) -> Result<StreamFanoutResult, Status> {
        let result = self
            .run_stream_query(super::stream_run::StreamQuery {
                request_id,
                vector,
                k,
                initial_floor,
                filters,
                collect: super::stream_run::Collect::Rows,
            })
            .await?;
        Ok(StreamFanoutResult {
            hits: result.hits,
            opportunistic: result.opportunistic,
            summaries: result.summaries,
            floors_sent: result.floors_sent,
            shards_floor_pruned: result.shards_floor_pruned,
            seeded_cap: result.seeded_cap,
            seeded_cap_dropped: result.seeded_cap_dropped,
            seeded_cap_lowered: result.seeded_cap_lowered,
        })
    }
}

/// The most identity bytes a collector holds for the rows it keeps: no answer
/// that goes out in one message carries more.
const MAX_HELD_IDENTITY_BYTES: usize = crate::MAX_MESSAGE_BYTES;

/// A collected row, with the imported identity it arrived with, if any.
pub(super) struct HeldRow {
    pub(super) hit: MergedHit,
    pub(super) identity: Option<Box<crate::pb::DocumentIdentity>>,
}

impl Ranked for HeldRow {
    fn rank(&self, other: &Self) -> std::cmp::Ordering {
        cmp_hits(&self.hit, &other.hit)
    }
}

/// One 12-byte batch record.
fn record(rec: &[u8; 12]) -> (u64, f32) {
    let id = rec[..8].try_into().expect("8-byte id");
    let score = rec[8..].try_into().expect("4-byte score");
    (u64::from_le_bytes(id), f32::from_le_bytes(score))
}

pub(super) struct RowCollector {
    k: usize,
    best: BestRows<HeldRow>,
    /// For a tie-complete leg, the rows past the best `k` that tie the last
    /// of them. One row more than a leg may hold is kept: a better row may
    /// still end the tie, so only a finished leg is refused.
    tied: Option<Vec<HeldRow>>,
    /// The rows that were ever held.
    seen: RowSet,
    /// Whether every batch carries one identity per row.
    inline_identities: bool,
    identity_bytes: usize,
    /// Rows found past a walk's deterministic end. They take no place in
    /// `best`, so no floor the coordinator broadcasts counts them.
    opportunistic: Vec<(u32, ScoredHit)>,
}

impl RowCollector {
    pub(super) fn new(k: u32, inline_identities: bool) -> Self {
        Self {
            k: k as usize,
            best: BestRows::new(k as usize),
            tied: None,
            seen: RowSet::with_capacity_and_hasher(k as usize * 2, Default::default()),
            inline_identities,
            identity_bytes: 0,
            opportunistic: Vec::new(),
        }
    }

    /// A collector for the leg of a fusion, whose rows come without their
    /// identities. A `tie_complete` one keeps every row that ties the `k`-th.
    pub(super) fn leg(k: u32, tie_complete: bool) -> Self {
        Self {
            tied: tie_complete.then(Vec::new),
            ..Self::new(k, false)
        }
    }

    /// The encoded bytes of the identities held.
    pub(super) fn identity_bytes(&self) -> usize {
        self.identity_bytes
    }

    /// The best `k` rows held so far, in no order. No row is dropped for it.
    pub(super) fn snapshot(&self) -> Vec<(u64, f32)> {
        let hits = self.best_hits().into_iter();
        hits.map(|hit| (hit.vector_id, hit.score)).collect()
    }

    /// The score of the `k`-th best of all the rows taken, or none while
    /// there are fewer. No row is dropped for it.
    pub(super) fn settled_kth(&self) -> Option<f32> {
        let hits = self.best_hits();
        let last = hits.iter().copied().max_by(|a, b| cmp_hits(a, b));
        last.filter(|_| hits.len() == self.k).map(|hit| hit.score)
    }

    /// The best `k` of the rows held, or all of them while there are fewer.
    fn best_hits(&self) -> Vec<&MergedHit> {
        let mut hits: Vec<&MergedHit> = self.best.rows().iter().map(|row| &row.hit).collect();
        if hits.len() > self.k {
            hits.select_nth_unstable_by(self.k, |a, b| cmp_hits(a, b));
            hits.truncate(self.k);
        }
        hits
    }

    pub(super) fn batch(
        &mut self,
        shard: usize,
        batch: crate::pb::StreamSearchBatch,
    ) -> Result<super::stream_run::BatchUpdate, Status> {
        let bytes = &batch.hits;
        if !bytes.len().is_multiple_of(12) {
            return Err(Status::internal(format!(
                "shard {shard} sent a misaligned batch of {} bytes",
                bytes.len()
            )));
        }
        check_identity_count(shard, &batch, bytes.len() / 12, self.inline_identities)?;
        if batch.opportunistic {
            self.set_aside(shard as u32, batch)?;
            return Ok(super::stream_run::BatchUpdate {
                full: false,
                kth: None,
            });
        }
        let mut identities = batch.identities.into_iter();
        for rec in bytes.as_chunks::<12>().0 {
            let (vector_id, score) = record(rec);
            let hit = MergedHit {
                vector_id,
                shard: shard as u32,
                score,
            };
            let identity = identities.next();
            let identity = identity.filter(|identity| !identity.document_key.is_empty());
            self.offer(hit, identity)?;
        }
        self.select(false);
        check_held_identities(self.identity_bytes)?;
        let kth = self.kth();
        Ok(super::stream_run::BatchUpdate {
            full: kth.is_some(),
            kth,
        })
    }

    /// Hold `hit` when it is new and may rank inside the top `k`.
    fn offer(
        &mut self,
        hit: MergedHit,
        identity: Option<crate::pb::DocumentIdentity>,
    ) -> Result<(), Status> {
        // Most rows of a deep search end here, on one comparison.
        let row = HeldRow {
            hit,
            identity: None,
        };
        let admitted = self.best.admits(&row);
        let ties = self.tied.is_some() && self.kth() == Some(hit.score);
        if !(admitted || ties) || !self.seen.insert((hit.shard, hit.vector_id)) {
            return Ok(());
        }
        if !admitted {
            self.tie(row);
            return Ok(());
        }
        self.identity_bytes += arrived_identity(&hit, identity.as_ref())?;
        self.best.push(HeldRow {
            identity: identity.map(Box::new),
            ..row
        });
        Ok(())
    }

    /// Keep the rows of an opportunistic batch that can still have a place
    /// beside the top k.
    fn set_aside(&mut self, shard: u32, batch: crate::pb::StreamSearchBatch) -> Result<(), Status> {
        let kth = self.kth();
        let mut identities = batch.identities.into_iter();
        for rec in batch.hits.as_chunks::<12>().0 {
            let (vector_id, score) = record(rec);
            let identity = identities.next();
            if kth.is_some_and(|kth| score < kth) {
                continue;
            }
            let identity = identity.filter(|identity| !identity.document_key.is_empty());
            let hit = MergedHit {
                vector_id,
                shard,
                score,
            };
            self.identity_bytes += arrived_identity(&hit, identity.as_ref())?;
            let hit = ScoredHit {
                vector_id,
                score,
                identity,
                ..Default::default()
            };
            self.opportunistic.push((shard, hit));
        }
        check_held_identities(self.identity_bytes)
    }

    /// The opportunistic rows held, with the shard that sent each.
    pub(super) fn take_opportunistic(&mut self) -> Vec<(u32, ScoredHit)> {
        std::mem::take(&mut self.opportunistic)
    }

    /// Take every row of `shard` out of the collection, each with the
    /// identity it arrived with, and forget which of its rows were seen:
    /// another copy of the shard numbers its rows on its own. No other row is
    /// dropped: one past the best `k` may take a place the shard's rows leave,
    /// and no floor shared so far accounts for it. The shard's opportunistic
    /// rows go for good: no floor counted them, so an answer without the
    /// shard leaves them out as well.
    pub(super) fn take_shard(&mut self, shard: usize) -> Vec<HeldRow> {
        let shard = shard as u32;
        let (taken, kept): (Vec<_>, Vec<_>) = (self.best.take().into_iter())
            .chain(self.tied.iter_mut().flat_map(std::mem::take))
            .partition(|row| row.hit.shard == shard);
        for row in kept {
            self.best.push(row);
        }
        self.seen.retain(|(of, _)| *of != shard);
        let dropped = self.opportunistic.extract_if(.., |(of, _)| *of == shard);
        let dropped = dropped.map(|(_, hit)| identity_bytes(hit.identity.as_ref()));
        let taken_bytes = taken
            .iter()
            .map(|row| identity_bytes(row.identity.as_deref()));
        self.identity_bytes -= dropped.chain(taken_bytes).sum::<usize>();
        taken
    }

    /// How many held rows score at least `floor`.
    pub(super) fn hits_from(&self, floor: f32) -> usize {
        let from = (self.best.rows().iter()).filter(|row| row.hit.score >= floor);
        from.count()
    }

    /// Put back rows [`Self::take_shard`] took.
    pub(super) fn restore(&mut self, rows: Vec<HeldRow>) -> Result<(), Status> {
        for row in rows {
            self.offer(row.hit, row.identity.map(|identity| *identity))?;
        }
        Ok(())
    }

    /// Part the best rows from the rest, when enough came in or `now`, and
    /// let go of the rest but for the ties of a tie-complete leg.
    fn select(&mut self, now: bool) {
        let kth = self.kth();
        let dropped = if now {
            self.best.settle()
        } else {
            self.best.select()
        };
        if self.tied.is_none() {
            let bytes = dropped.map(|row| identity_bytes(row.identity.as_deref()));
            self.identity_bytes -= bytes.sum::<usize>();
            return;
        }
        // A leg's rows carry no identities.
        let dropped: Vec<HeldRow> = dropped.collect();
        if self.kth() != kth {
            self.tied.iter_mut().for_each(Vec::clear);
        }
        for row in dropped {
            self.tie(row);
        }
    }

    /// The score of the last of the best `k` rows, as of the last selection.
    fn kth(&self) -> Option<f32> {
        self.best.last().map(|row| row.hit.score)
    }

    /// Keep a row past the best `k` of a tie-complete leg when it ties the
    /// last of them.
    fn tie(&mut self, row: HeldRow) {
        let kth = self.kth();
        if let Some(tied) = &mut self.tied {
            if Some(row.hit.score) == kth && tied.len() <= fusion::MAX_LEG_TIES {
                tied.push(row);
            }
        }
    }

    /// The best `k` rows and the ties of a tie-complete leg, best first, each
    /// with the identity it arrived with.
    pub(super) fn finish(mut self) -> Result<Vec<HeldRow>, Status> {
        self.select(true);
        let mut tied = self.tied.take().unwrap_or_default();
        fusion::LegCut::raw(self.k, true).check("vector", self.k + tied.len())?;
        let mut all = self.best.into_sorted();
        tied.sort_unstable_by(HeldRow::rank);
        all.append(&mut tied);
        Ok(all)
    }
}

/// Refuse a batch that does not carry one identity per row where the stream
/// asked for them, or carries any where it did not.
pub(super) fn check_identity_count(
    shard: usize,
    batch: &crate::pb::StreamSearchBatch,
    rows: usize,
    inline_identities: bool,
) -> Result<(), Status> {
    let expected = if inline_identities { rows } else { 0 };
    if batch.identities.len() == expected {
        return Ok(());
    }
    Err(Status::internal(format!(
        "shard {shard} sent {} identities with a batch that requires {expected}",
        batch.identities.len()
    )))
}

/// Check the identity `hit` arrived with; returns its bytes.
pub(super) fn arrived_identity(
    hit: &MergedHit,
    identity: Option<&crate::pb::DocumentIdentity>,
) -> Result<usize, Status> {
    let Some(identity) = identity else {
        return Ok(0);
    };
    crate::source_archive::validate_identity(identity, identity.chunk_ordinal).map_err(|_| {
        Status::failed_precondition(format!(
            "shard {} sent an invalid identity for row {}",
            hit.shard, hit.vector_id
        ))
    })?;
    Ok(identity_bytes(Some(identity)))
}

pub(super) fn check_held_identities(bytes: usize) -> Result<(), Status> {
    if bytes > MAX_HELD_IDENTITY_BYTES {
        return Err(Status::resource_exhausted(
            "the identities of the collected rows exceed 256 MiB",
        ));
    }
    Ok(())
}

pub(super) fn identity_bytes(identity: Option<&crate::pb::DocumentIdentity>) -> usize {
    identity.map_or(0, prost::Message::encoded_len)
}

#[cfg(test)]
mod tests {
    use super::*;

    impl RowCollector {
        /// Leave only the best `k` rows.
        fn settle(&mut self) {
            self.select(true);
        }
    }

    /// However rows arrive, and with one shard's rows taken out for its
    /// other copy and put back or left out on the way, the collector holds
    /// the best `k` of the rows it was left with, each with its identity,
    /// and counts the bytes of just those identities.
    #[test]
    fn a_shards_rows_come_out_and_go_back_whole() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = |below: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % below
        };
        let identity = |id: u64| crate::pb::DocumentIdentity {
            version: 1,
            document_key: format!("doc-{id}").into_bytes(),
            ..Default::default()
        };
        for round in 0..200 {
            // Above 64 a selection waits for more than one new row.
            let k = 1 + next(400) as usize;
            let mut rows = RowCollector::new(k as u32, true);
            let mut want: Vec<MergedHit> = Vec::new();
            for id in 0..next(80) {
                let shard = next(3) as u32;
                let batch: Vec<MergedHit> = (0..next(40))
                    .map(|row| MergedHit {
                        vector_id: id * 100 + row,
                        shard,
                        score: next(500) as f32,
                    })
                    .collect();
                let sent = crate::pb::StreamSearchBatch {
                    hits: batch
                        .iter()
                        .flat_map(|hit| {
                            let id = hit.vector_id.to_le_bytes();
                            id.into_iter().chain(hit.score.to_le_bytes())
                        })
                        .collect(),
                    identities: batch.iter().map(|hit| identity(hit.vector_id)).collect(),
                    ..Default::default()
                };
                let update = rows.batch(shard as usize, sent).unwrap();
                want.extend(batch);
                want.sort_by(cmp_hits);
                want.truncate(k);
                let kth = (want.len() == k).then(|| want[k - 1].score);
                assert!(update.kth <= kth, "a floor above the k-th row");
                match next(8) {
                    0 => {
                        rows.settle();
                        let taken = rows.take_shard(shard as usize);
                        rows.restore(taken).unwrap();
                    }
                    1 => {
                        rows.settle();
                        let taken = rows.take_shard(shard as usize);
                        let held = want.iter().filter(|hit| hit.shard == shard);
                        assert_eq!(taken.len(), held.count(), "round {round}");
                        want.retain(|hit| hit.shard != shard);
                    }
                    _ => {}
                }
            }
            // The other rounds end with rows no selection has weighed yet.
            if round % 2 == 0 {
                rows.settle();
                let bytes = (want.iter()).map(|hit| identity_bytes(Some(&identity(hit.vector_id))));
                assert_eq!(rows.identity_bytes, bytes.sum::<usize>(), "round {round}");
            }
            assert_eq!(rows.settled_kth(), want.get(k - 1).map(|hit| hit.score));
            let mut shown = rows.snapshot();
            shown.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            assert_eq!(shown.len(), want.len(), "round {round}, k {k}");
            let scores = want.iter().map(|hit| hit.score);
            assert!(shown.iter().map(|row| row.1).eq(scores), "round {round}");
            let got = rows.finish().unwrap();
            assert_eq!(got.len(), want.len(), "round {round}, k {k}");
            for (got, want) in got.iter().zip(&want) {
                assert_eq!(cmp_hits(&got.hit, want), std::cmp::Ordering::Equal);
                assert_eq!(got.identity.as_deref(), Some(&identity(want.vector_id)));
            }
        }
    }
}
