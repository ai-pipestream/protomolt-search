//! What a walk reports as it goes.

/// What a walk reports as it goes: every exactly scored allowed node at
/// layer 0 and each expansion. A plain search uses [`NoHook`].
pub trait Hook {
    /// An allowed node was scored at layer 0: its id, the traversal
    /// kernel's score, and its row (for the scalar rescoring of anything
    /// that leaves the provider).
    fn scored(&mut self, node: u32, score: f32, row: &[f32]);
    /// After each expansion; `false` stops the walk.
    fn hop(&mut self) -> bool;
    /// Current exact score floor for layer-0 floor pruning.
    #[inline]
    fn current_floor(&self) -> f32 {
        f32::NEG_INFINITY
    }
    /// The floor below which an opportunistic walk keeps no candidate: at
    /// most [`Hook::current_floor`].
    #[inline]
    fn candidate_floor(&self) -> f32 {
        self.current_floor()
    }
    /// The walk passed the point where its deterministic walk ends: every
    /// row scored from here on is opportunistic.
    #[inline]
    fn opportunistic(&mut self) {}
}

pub struct NoHook;

impl Hook for NoHook {
    #[inline]
    fn scored(&mut self, _node: u32, _score: f32, _row: &[f32]) {}
    #[inline]
    fn hop(&mut self) -> bool {
        true
    }
}

/// Unary walk hook carrying a static prune floor and the lower floor an
/// opportunistic walk keeps candidates down to.
pub struct FloorHook {
    pub prune: f32,
    pub candidate: f32,
}

impl FloorHook {
    /// A hook whose walk keeps no candidate below `prune`.
    pub fn at(prune: f32) -> Self {
        Self {
            prune,
            candidate: prune,
        }
    }
}

impl Hook for FloorHook {
    #[inline]
    fn scored(&mut self, _node: u32, _score: f32, _row: &[f32]) {}
    #[inline]
    fn hop(&mut self) -> bool {
        true
    }
    #[inline]
    fn current_floor(&self) -> f32 {
        self.prune
    }
    #[inline]
    fn candidate_floor(&self) -> f32 {
        self.candidate.min(self.prune)
    }
}
