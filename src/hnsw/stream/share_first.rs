//! Share-first streaming: a beam sized to the shard's share of `k` runs
//! first with no live cutoff, its rows go out, and the walk then widens
//! from the same frontier with the shared floor pruning it.

use crate::hnsw::counters;
use crate::vector::VectorSearchOptions;

use super::super::graph::{self, Frontier, Hook, Walk};
use super::super::plan::Plan;
use super::super::stream_hook::StreamHook;
use super::super::{HnswIndex, SearchStats};

impl HnswIndex {
    /// The share beam `ef1`, then the widened walk to `ef`: the beam's
    /// rows, the work and how the walk ended.
    pub(super) fn share_first_walk(
        &self,
        (ef1, ef): (usize, usize),
        plan: &Plan<'_>,
        hook: &mut StreamHook<'_>,
        scratch: &mut graph::Scratch,
    ) -> (Vec<graph::Scored>, SearchStats, Walk) {
        let p1 = plan.patience(ef1);
        // Trial measurement: hold a preset floor back until the share beam
        // is out, as if the cutoff arrived only then.
        let held = hold_floor().then(|| std::mem::replace(hook.floor, f32::NEG_INFINITY));
        // The share beam runs to its end before the live floor may prune
        // the walk; the clamp then takes up what it scored.
        let clamp = hook.live_clamp.take();
        let query = hook.query;
        let mut rows = std::mem::take(&mut scratch.recorded);
        rows.clear();
        let mut recording = Recording {
            inner: &mut *hook,
            rows,
        };
        // The share beam is narrow on purpose, so what it still finds late
        // is no sign that the search needs more than the full beam.
        let share = Plan {
            settle: None,
            ..*plan
        };
        let timer = counters::Timer::start();
        let (_, mut stats, walk) = self.walk_plan(query, ef1, p1, &share, scratch, &mut recording);
        timer.stop(counters::SHARE_WALK_NS);
        let timer = counters::Timer::start();
        // The best of every row the share beam scored, up to the full beam
        // and in no order: the widened walk starts from all of them.
        let mut res = recording.rows;
        hook.live_clamp = clamp.map(|mut clamp| {
            clamp.offer_all(res.iter().map(|r| r.score));
            clamp
        });
        counters::count(counters::SHARE_ROWS, res.len() as u64);
        best_unordered(&mut res, ef);
        if let Some(held) = held {
            *hook.floor = hook.floor.max(held);
        }
        hook.clamp_floor_changed();
        if walk != Walk::Completed && walk != Walk::FloorPruned {
            res.sort_unstable_by(best_first);
            return (res, stats, walk);
        }
        // Publish the share at once and take up any cutoff the coordinator
        // has sent before widening.
        hook.flush();
        if tag_late() {
            hook.opportunistic();
        }
        if !hook.hop() {
            return (res, stats, Walk::Stopped);
        }
        timer.stop(counters::SHARE_SETTLE_NS);
        let timer = counters::Timer::start();
        let from = Frontier {
            results: &res,
            stats: &mut stats,
        };
        let (widened, walk) = self.widen_plan(hook.query, ef, plan, from, scratch, hook);
        timer.stop(counters::WIDEN_NS);
        scratch.recorded = res;
        (widened, stats, walk)
    }
}

/// Best score first, then the lower node.
fn best_first(a: &graph::Scored, b: &graph::Scored) -> std::cmp::Ordering {
    b.score.total_cmp(&a.score).then(a.node.cmp(&b.node))
}

/// Keep the best `n` of `rows` in no order: the widened walk takes them
/// into a beam, so sorting them all would be wasted.
fn best_unordered(rows: &mut Vec<graph::Scored>, n: usize) {
    if rows.len() > n && n > 0 {
        rows.select_nth_unstable_by(n - 1, best_first);
    }
    rows.truncate(n);
}

/// Trial: the share-sized first beam, `k·p + λ·sqrt(k·p·(1−p))` with
/// `λ` from `PROTOMOLT_TRIAL_SHARE_FIRST_LAMBDA`, for an unfiltered walk
/// whose request shares a floor; `None` when unset or not narrower.
///
/// `PROTOMOLT_TRIAL_SHARE_FIRST_SPARE` adds `c·sqrt(eligible)` rows for
/// what the graph itself misses at a beam that size.
pub(super) fn share_first_ef(
    options: &VectorSearchOptions<'_>,
    ef: usize,
    eligible: usize,
) -> Option<usize> {
    let shape = options.share_first.or_else(env_share_first)?;
    let spec = options.floor_prune.filter(|spec| spec.enabled)?;
    let p = (f64::from(spec.share_ppm) / 1_000_000.0).clamp(0.0, 1.0);
    let kp = spec.floor_k as f64 * p;
    let ef1 = (kp
        + f64::from(shape.lambda) * (kp * (1.0 - p)).max(0.0).sqrt()
        + f64::from(shape.spare) * (eligible as f64).sqrt())
    .ceil() as usize;
    let ef1 = ef1.max(super::super::EF_FLOOR);
    (ef1 < ef).then_some(ef1)
}

/// Trial: what a share-first beam keeps past the share itself,
/// `lambda * sqrt(k*p*(1-p)) + spare * sqrt(eligible)`; zero when the walk
/// is not share-first.
pub(super) fn share_first_margin(options: &VectorSearchOptions<'_>, eligible: usize) -> usize {
    let (Some(shape), Some(spec)) = (
        options.share_first.or_else(env_share_first),
        options.floor_prune.filter(|spec| spec.enabled),
    ) else {
        return 0;
    };
    let p = (f64::from(spec.share_ppm) / 1_000_000.0).clamp(0.0, 1.0);
    let kp = spec.floor_k as f64 * p;
    (f64::from(shape.lambda) * (kp * (1.0 - p)).max(0.0).sqrt()
        + f64::from(shape.spare) * (eligible as f64).sqrt())
    .ceil() as usize
}

/// Trial measurement: the share-first shape from
/// `PROTOMOLT_TRIAL_SHARE_FIRST_LAMBDA` and `..._SPARE` when the request
/// names none.
#[cfg(any(test, feature = "trial-knobs"))]
fn env_share_first() -> Option<crate::vector::ShareFirst> {
    static S: std::sync::OnceLock<Option<crate::vector::ShareFirst>> = std::sync::OnceLock::new();
    *S.get_or_init(|| {
        let var = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<f32>().ok());
        Some(crate::vector::ShareFirst {
            lambda: var("PROTOMOLT_TRIAL_SHARE_FIRST_LAMBDA")?,
            spare: var("PROTOMOLT_TRIAL_SHARE_FIRST_SPARE").unwrap_or(0.0),
        })
    })
}

/// Without the `trial-knobs` feature the environment names no shape.
#[cfg(not(any(test, feature = "trial-knobs")))]
fn env_share_first() -> Option<crate::vector::ShareFirst> {
    None
}

/// Trial: a hook that keeps every row it is told about, for the widened
/// walk of a share-first search.
struct Recording<'h, H: Hook> {
    inner: &'h mut H,
    rows: Vec<graph::Scored>,
}

impl<H: Hook> Hook for Recording<'_, H> {
    fn scored(&mut self, node: u32, score: f32, row: &[f32]) {
        self.rows.push(graph::Scored { score, node });
        self.inner.scored(node, score, row);
    }

    fn hop(&mut self) -> bool {
        self.inner.hop()
    }

    fn current_floor(&self) -> f32 {
        self.inner.current_floor()
    }

    fn candidate_floor(&self) -> f32 {
        self.inner.candidate_floor()
    }

    fn opportunistic(&mut self) {
        self.inner.opportunistic();
    }
}

/// Trial: rows the widened walk finds are tagged opportunistic.
fn tag_late() -> bool {
    trial_switch("PROTOMOLT_TRIAL_SHARE_FIRST_TAG_LATE", &TAG_LATE)
}

/// Trial: a preset floor is held back until the share beam is out.
fn hold_floor() -> bool {
    trial_switch("PROTOMOLT_TRIAL_SHARE_FIRST_HOLD_FLOOR", &HOLD_FLOOR)
}

static TAG_LATE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
static HOLD_FLOOR: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

/// Whether `name` is set, read once; always off without `trial-knobs`.
fn trial_switch(name: &str, read: &std::sync::OnceLock<bool>) -> bool {
    cfg!(any(test, feature = "trial-knobs")) && *read.get_or_init(|| std::env::var(name).is_ok())
}
