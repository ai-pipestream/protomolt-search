//! The best rows a streaming scan has found on its own shard. With
//! `StartStreamSearch.keep_rows` the caller keeps only that many rows, so a
//! row under as many better ones of the same shard is in no answer. With
//! `keep_parents` it keeps that many parents and lists their chunks down to
//! the last one's best, so a chunk under as many better parents of the same
//! shard is in no answer either. The scan needs no word from the coordinator
//! to leave them out.

use super::own_parents::BestParents;
use super::stream_scan::{emit_stream_batch, BatchPacking, EmittedRows, StreamScanCtx};
use crate::best_rows::{BestRows, Ranked};
use crate::node::*;
use crate::pb::StartStreamSearch;
use crate::vector::VectorStreamBatch;

/// Refuse a number of rows or parents that a scan cannot cut by.
pub(crate) fn check_kept(start: &StartStreamSearch) -> Result<(), Status> {
    let refused = match (start.keep_rows, start.keep_parents) {
        (Some(0), _) => "keep_rows must be at least 1",
        (_, Some(0)) => "keep_parents must be at least 1",
        (Some(_), _) if start.collapse_parents => {
            "keep_rows counts rows; a collapse stream keeps parents"
        }
        (_, Some(_)) if !start.collapse_parents => {
            "keep_parents counts parents; only a collapse stream keeps them"
        }
        _ => return Ok(()),
    };
    Err(Status::invalid_argument(refused))
}

/// A score alone. No scan emits a NaN score.
struct Score(f32);

impl Ranked for Score {
    fn rank(&self, other: &Self) -> std::cmp::Ordering {
        other.0.total_cmp(&self.0)
    }
}

/// What the caller keeps the best of.
enum Best {
    Rows(BestRows<Score>),
    /// With the parent of every row of the shard.
    Parents(BestParents, Arc<Vec<u64>>),
}

impl Best {
    fn floor(&self) -> Option<f32> {
        match self {
            Best::Rows(rows) => rows.last().map(|last| last.0),
            Best::Parents(parents, _) => parents.floor(),
        }
    }

    fn take_in<'a>(&mut self, rows: impl Iterator<Item = (&'a i64, &'a f32)>) {
        match self {
            Best::Rows(best) => {
                for (_, &score) in rows {
                    let score = Score(score);
                    if best.admits(&score) {
                        best.push(score);
                    }
                }
                drop(best.select());
            }
            Best::Parents(best, parents) => {
                for (&slot, &score) in rows {
                    best.add(parents[slot as usize], score);
                }
                best.select();
            }
        }
    }
}

/// The best scores of one scan, and what is left of the batch at hand.
pub(super) struct OwnTop {
    /// The rows given back by every cut, less those trimmed since.
    kept: u64,
    best: Best,
    slots: Vec<i64>,
    scores: Vec<f32>,
}

impl OwnTop {
    /// `None` where the caller names no number to keep. `parents` is there
    /// for a collapse.
    pub(super) fn of(start: &StartStreamSearch, parents: Option<&ParentMap>) -> Option<Self> {
        let best = match (start.keep_rows, start.keep_parents, parents) {
            (Some(keep), _, None) => Best::Rows(BestRows::new(keep as usize)),
            (_, Some(keep), Some(of)) => {
                Best::Parents(BestParents::new(keep as usize), Arc::clone(&of.rows))
            }
            _ => return None,
        };
        Some(Self {
            kept: 0,
            best,
            slots: Vec::new(),
            scores: Vec::new(),
        })
    }

    /// The score a row needs to be of use: that of the last of the best rows
    /// when they were last selected, or the lowest at which a chunk of the
    /// best parents is listed. Rows equal to it still count, as the caller
    /// orders ties.
    pub(super) fn floor(&self) -> Option<f32> {
        self.best.floor()
    }

    /// How many rows the stream was given, trimmed ones left out.
    pub(super) fn kept(&self) -> u64 {
        self.kept
    }

    /// Count the rows of `batch` in, and give back those that may still be
    /// in an answer, in the order they came.
    pub(super) fn cut<'a>(&'a mut self, batch: &VectorStreamBatch<'_>) -> VectorStreamBatch<'a> {
        // A negative slot is padding, not a row.
        let rows = || {
            let all = batch.slots.iter().zip(batch.scores);
            all.filter(|(slot, _)| **slot >= 0)
        };
        self.best.take_in(rows());
        let floor = self.floor().unwrap_or(f32::NEG_INFINITY);
        self.slots.clear();
        self.scores.clear();
        for (&slot, &score) in rows() {
            if score >= floor {
                self.slots.push(slot);
                self.scores.push(score);
            }
        }
        self.kept += self.slots.len() as u64;
        VectorStreamBatch {
            query_index: batch.query_index,
            block_base: batch.block_base,
            scores: &self.scores,
            slots: &self.slots,
            opportunistic: batch.opportunistic,
        }
    }

    /// Take the rows that later ones pushed out of every answer back out of
    /// what the client has not read. `stride` is the size of a packed row.
    pub(super) fn trim(&mut self, tx: &BacklogTx<StreamSearchResponse>, stride: usize) {
        let Some(floor) = self.floor() else {
            return;
        };
        tx.trim(|message| {
            let Some(stream_search_response::Payload::Batch(batch)) = &mut message.payload else {
                return true;
            };
            self.kept -= drop_rows_under(floor, stride, &mut batch.hits, &mut batch.identities);
            !batch.hits.is_empty()
        });
    }
}

/// The best rows a full scan cuts its batches by. A walk has rules of its
/// own for the rows it finds and when it ends.
pub(super) fn own_top(
    index: &VectorIndex,
    start: &StartStreamSearch,
    parents: Option<&ParentMap>,
) -> Option<OwnTop> {
    let contract = index.descriptor().quality_contract;
    let exhaustive = contract == crate::vector::QualityContract::ExhaustiveQuantized;
    OwnTop::of(start, parents).filter(|_| exhaustive)
}

/// Send the rows of a batch that may be in an answer, and raise the scan's
/// floor to the shard's own.
pub(super) fn emit_own_top(
    batch: &crate::vector::VectorStreamBatch<'_>,
    own: Option<&mut OwnTop>,
    ctx: &StreamScanCtx,
    packing: &BatchPacking<'_>,
    emitted: &mut EmittedRows,
) -> VectorStreamControl {
    let Some(own) = own else {
        return emit_stream_batch(batch, ctx, packing, emitted);
    };
    let kept = own.cut(batch);
    if !kept.slots.is_empty()
        && emit_stream_batch(&kept, ctx, packing, emitted) == VectorStreamControl::Stop
    {
        return VectorStreamControl::Stop;
    }
    own.trim(&ctx.scan_tx, packing.stride());
    own.floor().map_or(
        VectorStreamControl::Continue,
        VectorStreamControl::RaiseFloor,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn top(keep: Option<u32>) -> Option<OwnTop> {
        let start = StartStreamSearch {
            keep_rows: keep,
            ..Default::default()
        };
        OwnTop::of(&start, None)
    }

    fn cut(top: &mut OwnTop, rows: &[(i64, f32)]) -> Vec<i64> {
        let (slots, scores): (Vec<i64>, Vec<f32>) = rows.iter().copied().unzip();
        let batch = VectorStreamBatch {
            query_index: 0,
            block_base: 0,
            scores: &scores,
            slots: &slots,
            opportunistic: false,
        };
        let kept = top.cut(&batch);
        assert_eq!(kept.slots.len(), kept.scores.len());
        kept.slots.to_vec()
    }

    #[test]
    fn a_scan_whose_caller_names_no_number_of_rows_is_not_cut() {
        assert!(top(None).is_none());
    }

    #[test]
    fn no_rows_and_a_number_of_the_wrong_kind_are_refused() {
        for (keep_rows, keep_parents, collapse_parents, said) in [
            (Some(0), None, false, "keep_rows must be at least 1"),
            (Some(3), None, true, "keeps parents"),
            (None, Some(0), true, "keep_parents must be at least 1"),
            (None, Some(3), false, "only a collapse"),
        ] {
            let refused = check_kept(&StartStreamSearch {
                keep_rows,
                keep_parents,
                collapse_parents,
                ..Default::default()
            });
            let refused = refused.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
            assert!(refused.message().contains(said), "{refused}");
        }
    }

    #[test]
    fn a_batch_keeps_the_best_rows_so_far_with_every_tie_of_the_last_one() {
        let mut top = top(Some(2)).unwrap();
        assert_eq!(cut(&mut top, &[(0, -1.0)]), [0]);
        assert_eq!(top.floor(), None, "one row of two is no floor yet");
        let batch = [(1, -2.0), (2, 0.5), (3, -1.0), (4, -1.0)];
        assert_eq!(cut(&mut top, &batch), [2, 3, 4]);
        assert_eq!(top.floor(), Some(-1.0));
        assert_eq!(cut(&mut top, &[(5, -1.5)]), [0_i64; 0]);
        assert_eq!(cut(&mut top, &[(6, 0.5), (7, 0.25), (8, 0.5)]), [6, 8]);
        assert_eq!(top.floor(), Some(0.5));
        assert_eq!(top.kept(), 6);
        assert_eq!(
            cut(&mut top, &[(-1, 9.0), (9, 0.5)]),
            [9],
            "padding is no row"
        );
    }

    /// Rows that come best last push the ones before them out of the answer,
    /// also those that were sent and not read yet.
    #[tokio::test]
    async fn unread_rows_go_once_better_ones_came() {
        const ROWS: i64 = 4096;
        const BATCHES: i64 = 40;
        let budget = StreamBacklog::default();
        let (tx, mut rx) = backlog(&budget);
        let mut top = top(Some(100)).unwrap();
        for first in (0..BATCHES).map(|batch| batch * ROWS) {
            let rows: Vec<(i64, f32)> = (first..first + ROWS).map(|i| (i, i as f32)).collect();
            // A scan learns of its own floor only after the batch.
            let hits = rows.iter().flat_map(|(slot, score)| {
                [&(*slot as u64).to_le_bytes()[..], &score.to_le_bytes()].concat()
            });
            let batch = crate::pb::StreamSearchBatch {
                hits: hits.collect(),
                identities: Vec::new(),
                opportunistic: false,
            };
            tx.send(StreamSearchResponse {
                payload: Some(stream_search_response::Payload::Batch(batch)),
            })
            .unwrap();
            cut(&mut top, &rows);
            top.kept += ROWS as u64 - 100;
            top.trim(&tx, 12);
            assert!(budget.used() <= STARTS_AT_ONCE, "{} bytes", budget.used());
        }
        drop(tx);
        let mut read = Vec::new();
        while let Some(message) = rx.recv().await {
            let Some(stream_search_response::Payload::Batch(batch)) = message.unwrap().payload
            else {
                unreachable!("a batch");
            };
            let slots = batch.hits.chunks(12).map(|row| {
                let (slot, _) = row.split_at(8);
                i64::from_le_bytes(slot.try_into().unwrap())
            });
            read.extend(slots);
        }
        assert_eq!(top.kept(), read.len() as u64, "each row sent is counted");
        let best: Vec<i64> = (BATCHES * ROWS - 100..BATCHES * ROWS).collect();
        assert!(read.ends_with(&best));
    }
}
