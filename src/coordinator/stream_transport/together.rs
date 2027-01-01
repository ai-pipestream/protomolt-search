//! The shards of one fan-out that widen together: a shard whose graph walks
//! were still finding good rows at the end of their beam pauses, and once
//! every shard has come that far the pausing ones hear what a row has to
//! score to matter to the whole answer. A coordinator works the score out;
//! a relay asks its parent for it.
//!
//! The score depends on what every shard's first beam found and on nothing
//! else, so the answer is the same in whatever order the shards finish.

use super::*;
use crate::pb::{StreamUnsettled, StreamWidenBar, StreamWidenOffer};

/// For small `k` the bar is not the answer's last place but one this many
/// times as deep, up to [`BAR_DEEPEST`]: a row found late that comes close
/// to the answer says that better ones may still be out there.
const BAR_DEPTH: usize = 2;
const BAR_DEEPEST: usize = 100;

/// The place of the row whose score is the bar of an answer of `k` rows.
fn bar_place(k: usize) -> usize {
    k.max(BAR_DEEPEST.min(BAR_DEPTH * k))
}

/// How many of its best scores a shard reports for an answer of `k` rows:
/// none when the bar is the `k`-th row, which the rows themselves tell.
fn reported(k: u32) -> u32 {
    if bar_place(k as usize) > k as usize {
        k
    } else {
        0
    }
}

/// The offer of a query for `k` rows whose shards may wait `max_wait_ms`.
/// With `first_depth` each shard's first beam is that deep, and the bar is
/// the cap its rows prove (`StreamWidenOffer.first_depth`).
pub(in crate::coordinator) fn widen_offer(
    k: u32,
    max_wait_ms: u32,
    first_depth: Option<u32>,
) -> StreamWidenOffer {
    StreamWidenOffer {
        max_wait_ms,
        // The cap lies at the answer's last place, which the rows tell.
        best_scores: if first_depth.is_some() {
            0
        } else {
            reported(k)
        },
        // A shard that cannot keep its paused walks does the whole work
        // alone rather than skip it: `Together::check_rows` takes its rows.
        rows_before_bar: true,
        first_depth,
    }
}

/// How far each shard of a fan-out has come.
pub(crate) struct Together {
    offered: bool,
    /// The offer lets a paused shard go on alone and send rows before it
    /// is told the bar (`StreamWidenOffer.rows_before_bar`).
    rows_before_bar: bool,
    /// Per shard, its answer up to where it paused, until it has finished.
    paused: Vec<Option<StreamSearchSummary>>,
    /// Per shard, that answer was taken for its whole one.
    stood: Vec<bool>,
    /// Per shard, the best scores it reported.
    best: Vec<Vec<f32>>,
    /// The first beams are shallow, and the bar is the cap their rows prove.
    caps: bool,
    told: bool,
    /// The bar the paused shards were told.
    bar: Option<f32>,
    /// The shard timeout passed: a paused shard that stands from here
    /// waited too long, and did not fail.
    ran_out: bool,
}

impl Together {
    /// Before any of `shards` has answered a start that carried `offer`.
    pub(crate) fn new(shards: usize, offer: Option<&StreamWidenOffer>) -> Self {
        Self {
            offered: offer.is_some(),
            rows_before_bar: offer.is_some_and(|offer| offer.rows_before_bar),
            paused: vec![None; shards],
            stood: vec![false; shards],
            best: vec![Vec::new(); shards],
            caps: offer.is_some_and(|offer| offer.first_depth.is_some()),
            told: false,
            bar: None,
            ran_out: false,
        }
    }

    /// Whether `shard` has paused and not finished since.
    pub(crate) fn is_paused(&self, shard: usize) -> bool {
        self.paused[shard].is_some()
    }

    /// Whether the fan-out took `shard`'s answer up to the pause: what it
    /// still sends counts no more.
    pub(crate) fn stood(&self, shard: usize) -> bool {
        self.stood[shard]
    }

    /// The paused shards' answers so far.
    pub(crate) fn paused(&self) -> impl Iterator<Item = &StreamSearchSummary> {
        self.paused.iter().flatten()
    }

    /// The shards that are paused.
    pub(crate) fn shards(&self) -> Vec<usize> {
        let paused = self.paused.iter().enumerate();
        paused
            .filter_map(|(shard, scan)| scan.is_some().then_some(shard))
            .collect()
    }

    /// `shard` paused. Its certificate up to there comes back, to be checked
    /// as its summary would be.
    pub(crate) fn pause(
        &mut self,
        shard: usize,
        unsettled: StreamUnsettled,
    ) -> Result<&StreamSearchSummary, Status> {
        if !self.offered || self.told || self.is_paused(shard) {
            return Err(Status::internal(format!(
                "shard {shard} paused its scan unasked or twice"
            )));
        }
        let mut scan = unsettled
            .scan
            .ok_or_else(|| Status::internal("a paused scan without its certificate"))?;
        self.best[shard] = std::mem::take(&mut scan.best_scores);
        Ok(self.paused[shard].insert(scan))
    }

    /// Refuse rows of a shard that is paused and has not been told to go on,
    /// unless the offer let it go on alone when it cannot keep its walks.
    pub(crate) fn check_rows(&self, shard: usize) -> Result<(), Status> {
        if self.is_paused(shard) && !self.told && !self.rows_before_bar {
            return Err(Status::internal(format!(
                "shard {shard} sent rows while its scan was paused"
            )));
        }
        Ok(())
    }

    /// `shard` finished with `summary`: take its best scores out of it.
    pub(crate) fn finished(&mut self, shard: usize, summary: &mut StreamSearchSummary) {
        let best = std::mem::take(&mut summary.best_scores);
        // A shard that paused reported the same scores then.
        if self.paused[shard].take().is_none() && !self.stood[shard] {
            self.best[shard] = best;
        }
    }

    /// Take the answer of a paused `shard` up to the pause for its whole
    /// one, because it failed or ran out of time since.
    pub(crate) fn stand(&mut self, shard: usize) -> Option<StreamSearchSummary> {
        let mut scan = self.paused[shard].take()?;
        self.stood[shard] = true;
        if let Some(widening) = &mut scan.widening {
            // A relay may have counted some of its shards' skips already.
            let skipped = widening.skipped_wait_ended + widening.skipped_failed;
            let left = widening.paused.saturating_sub(skipped);
            match self.ran_out {
                true => widening.skipped_wait_ended += left,
                false => widening.skipped_failed += left,
            }
        }
        Some(scan)
    }

    /// The shard timeout passed: the paused shards that stand from here
    /// count as waits that ended.
    pub(crate) fn time_ran_out(&mut self) {
        self.ran_out = true;
    }

    /// Whether the paused shards are all that is left of `remaining`, and
    /// have not been told the bar yet.
    pub(crate) fn all_paused(&self, remaining: usize) -> bool {
        !self.told && remaining > 0 && self.paused().count() == remaining
    }

    /// The best `most` scores the shards reported, best first.
    pub(crate) fn best_scores(&self, most: usize) -> Vec<f32> {
        let mut all: Vec<f32> = self.best.iter().flatten().copied().collect();
        all.sort_unstable_by(|a, b| b.total_cmp(a));
        all.truncate(most);
        all
    }

    /// The bar of an answer of `k` rows whose `k`-th scores `kth`: none when
    /// the shards have fewer rows between them than it takes.
    /// Under a first depth it is the cap: just under that `k`-th, which
    /// rows of the answer prove, whatever the shards find past it.
    pub(in crate::coordinator) fn bar(&self, k: u32, kth: Option<f32>) -> StreamWidenBar {
        let place = bar_place(k as usize);
        let score = if self.caps {
            kth.map(f32::next_down)
        } else if reported(k) == 0 {
            kth
        } else {
            self.best_scores(place).get(place - 1).copied()
        };
        StreamWidenBar { score }
    }

    /// `bar` is going out.
    pub(crate) fn told(&mut self, bar: StreamWidenBar) {
        self.told = true;
        self.bar = bar.score;
    }

    /// Whether the first beams are shallow and the bar is their cap.
    pub(crate) fn caps(&self) -> bool {
        self.caps
    }

    /// The bar the paused shards were told, if any was.
    pub(crate) fn told_bar(&self) -> Option<f32> {
        self.bar
    }
}

/// How many scores a relay reports for the `each` its parent asks of every
/// shard: as deep as any bar of theirs lies.
pub(crate) fn relayed_scores(each: u32) -> usize {
    BAR_DEPTH * each as usize
}

impl StreamFanout {
    /// Tell every paused shard the bar, all at once, so that a shard whose
    /// lane is full holds up no other. Returns the shards that could not be
    /// told by `deadline`.
    pub(crate) async fn widen(
        &self,
        together: &mut Together,
        bar: StreamWidenBar,
        deadline: tokio::time::Instant,
    ) -> Vec<usize> {
        together.told(bar);
        let mut sends: Vec<_> = together
            .shards()
            .into_iter()
            .map(|shard| {
                let lane = self.floor_txs[shard].as_ref();
                Box::pin(async move {
                    let request = StreamSearchRequest {
                        payload: Some(stream_search_request::Payload::WidenBar(bar)),
                    };
                    let told = match lane {
                        Some(lane) => tokio::time::timeout_at(deadline, lane.send(request)).await,
                        None => return Some(shard),
                    };
                    (!matches!(told, Ok(Ok(())))).then_some(shard)
                })
            })
            .collect();
        crate::analyzer::join_all(&mut sends)
            .await
            .into_iter()
            .flatten()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary(best: &[f32]) -> StreamSearchSummary {
        StreamSearchSummary {
            best_scores: best.to_vec(),
            ..Default::default()
        }
    }

    #[test]
    fn a_small_answers_bar_lies_twice_as_deep_and_a_large_ones_at_its_end() {
        for (k, place, asked) in [
            (1, 2, 1),
            (10, 20, 10),
            (50, 100, 50),
            (99, 100, 99),
            (100, 100, 0),
            (1000, 1000, 0),
        ] {
            assert_eq!(bar_place(k), place, "k = {k}");
            assert_eq!(widen_offer(k as u32, 7, None).best_scores, asked, "k = {k}");
        }
        // What every child reports to a relay reaches as deep as the bar.
        assert!((1..100).all(|k| relayed_scores(k) >= bar_place(k as usize)));
    }

    #[test]
    fn the_bar_is_that_place_among_what_all_shards_report() {
        let mut together = Together::new(3, Some(&widen_offer(2, 7, None)));
        together.finished(0, &mut summary(&[0.9, 0.5]));
        assert_eq!(together.bar(2, Some(0.5)).score, None, "two rows of four");
        let unsettled = StreamUnsettled {
            scan: Some(summary(&[0.8, 0.7])),
        };
        together.pause(1, unsettled).unwrap();
        assert_eq!(together.bar(2, Some(0.8)).score, Some(0.5));
        together.finished(2, &mut summary(&[0.6]));
        assert_eq!(together.bar(2, Some(0.8)).score, Some(0.6));
        assert_eq!(together.bar(100, Some(0.3)).score, Some(0.3));
        // The report stays when the shard fails, or finishes without a bar.
        together.stand(1).unwrap();
        together.finished(1, &mut summary(&[]));
        assert_eq!(together.bar(2, None).score, Some(0.6));
    }

    /// A caller takes rows of a paused shard before it has told the bar only
    /// when its offer said that it does: the shard goes on alone then, when
    /// it cannot keep its walks. Without the offer's word such rows are a
    /// fault of the shard.
    #[test]
    fn rows_of_a_paused_shard_before_the_bar_are_taken_only_when_offered() {
        for takes_rows in [false, true] {
            let offer = StreamWidenOffer {
                rows_before_bar: takes_rows,
                ..widen_offer(2, 7, None)
            };
            assert!(
                widen_offer(2, 7, None).rows_before_bar,
                "a coordinator takes them"
            );
            let mut together = Together::new(2, Some(&offer));
            together.check_rows(0).unwrap();
            let unsettled = StreamUnsettled {
                scan: Some(summary(&[0.8, 0.7])),
            };
            together.pause(0, unsettled).unwrap();
            let early = together.check_rows(0);
            assert_eq!(early.is_ok(), takes_rows, "{early:?}");
            if let Err(refused) = early {
                assert!(refused.message().contains("while its scan was paused"));
            }
            together.check_rows(1).unwrap();
            together.told(StreamWidenBar { score: None });
            together.check_rows(0).unwrap();
        }
    }

    /// Under a first depth the bar is the cap: just under the answer's
    /// `k`-th row, at every `k`, and no shard reports scores for it.
    #[test]
    fn a_first_depth_bar_is_just_under_the_kth_row() {
        for k in [1, 10, 100, 1000] {
            let offer = widen_offer(k, 7, Some(4));
            assert_eq!(offer.best_scores, 0, "k = {k}");
            assert_eq!(offer.first_depth, Some(4));
            let mut together = Together::new(2, Some(&offer));
            assert_eq!(together.bar(k, None).score, None, "too few rows");
            let bar = together.bar(k, Some(0.5));
            assert_eq!(bar.score, Some(0.5f32.next_down()), "k = {k}");
            assert_eq!(together.told_bar(), None);
            together.told(bar);
            assert_eq!(together.told_bar(), bar.score);
        }
    }
}
