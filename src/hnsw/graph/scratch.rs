//! Per-thread working memory of a walk or an insertion.

use std::cell::RefCell;

use super::ranked::{Frontier, Key, Results};
use super::settle::{Found, PausedWalk};
use super::visited::{Marks, Visited};
use super::Scored;

/// An opportunistic walk stopped where its deterministic walk ended: the
/// candidates it kept, the expansions it may still take, the rows it
/// reached, and which layer search ran it, for a later resume.
pub(in crate::hnsw) struct Suspended {
    pub(super) deferred: Vec<Scored>,
    pub(super) hops_left: usize,
    pub(super) visited: Marks,
    /// The filter-aware beam ran the walk.
    pub(super) aware: bool,
}

/// Per-thread working memory: the visited set (one bit per row), the
/// candidate and result heaps, and the buffers insertion and the heuristic
/// reuse.
#[derive(Default)]
pub struct Scratch {
    visited: Visited,
    pub(in crate::hnsw) cand: Frontier,
    pub(in crate::hnsw) res: Results,
    pub(in crate::hnsw) nbrs: Vec<u32>,
    pub(in crate::hnsw) pool: Vec<Scored>,
    pub(in crate::hnsw) sel: Vec<u32>,
    /// Filter-aware walk: the disallowed neighbors of the node being
    /// expanded, the allowed rows about to be scored, and every allowed row
    /// scored at layer 0 (so a handoff to enumerate never scores them twice).
    pub(in crate::hnsw) routes: Vec<u32>,
    pub(in crate::hnsw) fresh: Vec<u32>,
    pub(super) scored_allowed: Vec<Scored>,
    /// The last walk's far probe routed it plain (`Route::plain_share`).
    pub(super) walked_plain: bool,
    /// Patience early-stop scratch: nodes inserted into the tracked window
    /// during the current hop, and the optional `top_k` (`< ef`) min-heap.
    pub(super) patience_added: Vec<u32>,
    pub(super) patience_top: Results,
    /// What a walk that may widen its beam remembers, and the buffer it
    /// ranks its results in.
    pub(super) found: Found,
    pub(super) ranks: Vec<Key>,
    /// The best rows met on the way back from the entry (`Beam::climb`).
    pub(super) climbed: Results,
    /// The allowed rows an opportunistic walk scored past its deterministic
    /// end, which leaves the results as they were there; `None` when the
    /// walk never went past it.
    pub(in crate::hnsw) late: Option<Vec<Scored>>,
    /// The spare allocation of `late`.
    pub(super) late_buffer: Vec<Scored>,
    /// The opportunistic phase a walk that defers it left for a resume.
    pub(in crate::hnsw) suspended: Option<Suspended>,
    /// The walk that ended unsettled and was told to pause.
    pub(in crate::hnsw) paused: Option<PausedWalk>,
    /// The candidates an opportunistic walk's deterministic walk pruned.
    pub(super) deferred: Vec<Scored>,
    /// The spare allocation of the rows a share-first walk's first stage
    /// scored.
    pub(in crate::hnsw) recorded: Vec<Scored>,
}

impl Scratch {
    pub(in crate::hnsw) fn begin(&mut self, n: usize) {
        self.visited.reset(n);
        self.cand.clear();
        self.res.clear();
        self.scored_allowed.clear();
        self.patience_added.clear();
        self.patience_top.clear();
        self.found.clear();
        self.climbed.clear();
        if let Some(late) = self.late.take() {
            self.late_buffer = late;
        }
        self.suspended = None;
        self.paused = None;
        self.deferred.clear();
    }

    /// Mark `node` visited; true when it was not.
    #[inline]
    pub(in crate::hnsw) fn visit(&mut self, node: u32) -> bool {
        self.visited.insert(node)
    }

    /// The rows the current walk reached.
    pub(super) fn visited_marks(&self) -> Marks {
        self.visited.marks()
    }

    /// Mark the rows a suspended walk reached, right after [`Self::begin`].
    pub(super) fn restore_visited(&mut self, marks: &Marks) {
        self.visited.restore(marks);
    }

    /// Whether the last walk's far probe routed it plain.
    #[inline]
    pub fn walked_plain(&self) -> bool {
        self.walked_plain
    }

    /// Whether the last walk reached `node`. An allowed row a filter-aware
    /// walk reached was scored and handed to its hook.
    pub fn seen(&self, node: u32) -> bool {
        self.visited.contains(node)
    }

    /// Allowed rows scored during the last filter-aware walk, with their
    /// traversal-kernel scores.
    #[inline]
    pub fn scored_allowed(&self) -> &[Scored] {
        &self.scored_allowed
    }

    /// The results, best first.
    pub(in crate::hnsw) fn drain_results(&mut self) -> Vec<Scored> {
        let mut out = Vec::with_capacity(self.res.len());
        self.res.drain_into(&mut out);
        out
    }
}

thread_local! {
    static SCRATCH: RefCell<Option<Box<Scratch>>> = const { RefCell::new(None) };
}

/// Run `f` with this thread's scratch. The scratch is taken out for the
/// duration, so a callback that searches again (a streaming sink, say)
/// gets a fresh one instead of a borrow panic.
pub fn with_scratch<R>(f: impl FnOnce(&mut Scratch) -> R) -> R {
    let mut scratch = SCRATCH
        .with(|cell| cell.borrow_mut().take())
        .unwrap_or_default();
    let out = f(&mut scratch);
    SCRATCH.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.is_none() {
            *slot = Some(scratch);
        }
    });
    out
}
