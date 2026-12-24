//! Where a shard ends one of its raw legs, and how much one answer holds.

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

    /// Bring the rows of several shards' legs into one leg, best first and
    /// ties by doc id, and end it here. `row` tells a row's doc id and score.
    pub(crate) fn apply<T>(
        self,
        leg: &str,
        rows: &mut Vec<T>,
        row: impl Fn(&T) -> (u64, f32),
    ) -> Result<(), Status> {
        rows.sort_by(|a, b| {
            let ((a_id, a), (b_id, b)) = (row(a), row(b));
            b.total_cmp(&a).then(a_id.cmp(&b_id))
        });
        let Some(last) = self.k.checked_sub(1).and_then(|last| rows.get(last)) else {
            return Ok(());
        };
        let last = row(last).1;
        rows.truncate(match self.max_ties {
            Some(_) => rows.partition_point(|other| row(other).1 >= last),
            None => self.k,
        });
        self.check(leg, rows.len())
    }
}

/// What the raw legs of one answer may weigh on the wire. An answer past it
/// is refused by the name of the leg, not by the transport.
pub(crate) struct LegBudget {
    k: usize,
    limit: usize,
    used: usize,
}

impl LegBudget {
    /// All of a message but 1 MiB, which is left for the scan's report.
    pub(crate) const MESSAGE: usize = crate::MAX_MESSAGE_BYTES - (1 << 20);

    pub(crate) fn new(k: usize, limit: usize) -> Self {
        Self { k, limit, used: 0 }
    }

    /// Account for one row of `leg` with its rerank candidate, if it has one.
    pub(crate) fn row(
        &mut self,
        leg: &str,
        candidate: Option<&crate::pb::RerankCandidatePayload>,
    ) -> Result<(), Status> {
        // A doc id, a score, and the tags and lengths around them.
        const ROW: usize = 32;
        self.used += ROW + candidate.map_or(0, prost::Message::encoded_len);
        if self.used <= self.limit {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "the rows of the {leg} leg at leg_k {} pass the {} bytes one answer holds; narrow \
             the search, lower leg_k, or leave out rerank candidates",
            self.k, self.limit
        )))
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

    #[test]
    fn several_legs_become_one_that_ends_at_the_cut() {
        let rows = [(9, 1.0), (4, 2.0), (7, 1.0), (1, 0.5), (3, 1.0)];
        let ids = |k, max_ties| {
            let mut rows = rows.to_vec();
            let cut = LegCut { k, max_ties };
            cut.apply("lexical", &mut rows, |row| *row)?;
            Ok::<_, Status>(rows.into_iter().map(|row| row.0).collect::<Vec<u64>>())
        };
        assert_eq!(ids(2, None).unwrap(), [4, 3]);
        assert_eq!(ids(2, Some(2)).unwrap(), [4, 3, 7, 9]);
        assert_eq!(ids(9, Some(0)).unwrap(), [4, 3, 7, 9, 1]);
        let refused = ids(2, Some(1)).unwrap_err();
        assert!(refused.message().contains("lexical leg"), "{refused}");
    }

    #[test]
    fn an_answer_past_its_budget_names_the_leg() {
        let candidate = crate::pb::RerankCandidatePayload {
            text: "a".repeat(100),
            ..Default::default()
        };
        let mut budget = LegBudget::new(3, 200);
        budget.row("vector", None).unwrap();
        budget.row("vector", Some(&candidate)).unwrap();
        let refused = budget.row("lexical", Some(&candidate)).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(refused.message().contains("lexical leg at leg_k 3"));
    }
}
