//! What random clusters went through.

/// What the clusters went through, to see that they went through enough.
#[derive(Default, Debug)]
pub(super) struct Tally {
    pub(super) splits: u64,
    pub(super) copies: u64,
    pub(super) leftovers_removed: u64,
    pub(super) replaced_removed: u64,
    /// Removals of a plan that the plane no longer listed when the node asked
    /// again.
    pub(super) not_listed_any_more: u64,
    /// Removals that waited because the plane counted on another copy of the
    /// node that was not ready.
    pub(super) not_ready_after_all: u64,
    /// Copies that the plane counted on and the node had removed.
    pub(super) missed: u64,
    pub(super) closed: u64,
    /// Shards that another node took over with the last writes.
    pub(super) moved: u64,
    /// Moves that were called off after the writes had stopped.
    pub(super) opened_again: u64,
    /// Shards that had moved when their old node would have let clients in again.
    pub(super) stayed_closed: u64,
    /// Copies whose source got another log before they were done.
    pub(super) began_anew: u64,
    /// Copies that had been the primary and got another image.
    pub(super) led: u64,
    /// Writes that a node took after another one had taken the shard over.
    pub(super) late_writes: u64,
    /// Reports and completions that came after the plane had heard more of their
    /// node.
    pub(super) overtaken: u64,
}

impl Tally {
    pub(super) fn add(&mut self, one: &Tally) {
        self.splits += one.splits;
        self.copies += one.copies;
        self.leftovers_removed += one.leftovers_removed;
        self.replaced_removed += one.replaced_removed;
        self.not_listed_any_more += one.not_listed_any_more;
        self.not_ready_after_all += one.not_ready_after_all;
        self.missed += one.missed;
        self.closed += one.closed;
        self.moved += one.moved;
        self.opened_again += one.opened_again;
        self.stayed_closed += one.stayed_closed;
        self.began_anew += one.began_anew;
        self.led += one.led;
        self.late_writes += one.late_writes;
        self.overtaken += one.overtaken;
    }

    /// Whether each way that a copy goes, or stays after all, came up.
    pub(super) fn is_enough(&self) -> bool {
        let ways = [
            self.splits,
            self.copies,
            self.leftovers_removed,
            self.replaced_removed,
            self.not_listed_any_more,
            self.not_ready_after_all,
            self.missed,
            self.closed,
            self.moved,
            self.opened_again,
            self.stayed_closed,
            self.began_anew,
            self.led,
            self.late_writes,
            self.overtaken,
        ];
        ways.iter().all(|&times| times > 10)
    }
}
