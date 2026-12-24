//! Where a shard ends one of its raw legs.

use tonic::Status;

/// The most rows a tie-complete leg carries past its `k`-th.
pub(crate) const MAX_LEG_TIES: usize = 1 << 20;

/// Where a leg ends: at its `k`-th row, or at the last row that ties it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LegCut {
    pub(crate) k: usize,
    /// How many rows past the `k`-th may tie it. The leg holds all of them
    /// or is refused. `None` leaves them out.
    pub(crate) max_ties: Option<usize>,
}

impl LegCut {
    /// The cut of a leg a coordinator merges with other shards' legs.
    /// `tie_complete` when its own cut depends on scores alone.
    pub(crate) fn raw(k: usize, tie_complete: bool) -> Self {
        Self {
            k,
            max_ties: tie_complete.then_some(MAX_LEG_TIES),
        }
    }

    /// Refuse a leg of `rows` rows that holds more ties than it may.
    pub(crate) fn check(self, leg: &str, rows: usize) -> Result<(), Status> {
        let Self { k, max_ties } = self;
        match max_ties {
            Some(max) if rows > k.saturating_add(max) => Err(Status::failed_precondition(format!(
                "more than {max} rows tie the last row of the {leg} leg at leg_k {k}, and a \
                 score blend needs every one of them; narrow the search, change leg_k, or use \
                 FUSION_MODE_GLOBAL_RANK"
            ))),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_leg_of_more_ties_than_it_may_carry_is_refused_by_name() {
        let cut = LegCut::raw(10, true);
        cut.check("vector", 10 + MAX_LEG_TIES).unwrap();
        let refused = cut.check("vector", 11 + MAX_LEG_TIES).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(refused.message().contains("vector leg at leg_k 10"));
        // A leg cut at its `k`-th row carries no tie to count.
        LegCut::raw(10, false).check("vector", 10).unwrap();
    }
}
