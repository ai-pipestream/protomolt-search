//! The coverage of a shard that sent none of its own: the leaf shards its
//! target last reported, summed without overflow.

use std::sync::Arc;
use std::time::Duration;

use tonic::Status;

use super::{KeptRow, RequestScope, ShardAnswer, ShardLoss};
use crate::coordinator::health_ledger::HealthLedger;
use crate::coordinator::request_policy::{RequestAsks, RequestPolicy};
use crate::coordinator::FanoutLimits;
use crate::pb::QueryStage;

const A: &str = "http://shard-a";
const B: &str = "http://shard-b";

fn scope() -> RequestScope {
    let asks = RequestAsks::default();
    let policy = RequestPolicy::resolve(asks, FanoutLimits::default(), true, None).unwrap();
    let shards = vec![A.into(), B.into()];
    RequestScope::new(policy, shards, Arc::new(HealthLedger::default()))
}

fn answered(scope: &RequestScope, shard: usize, target: &str) {
    scope.answered(ShardAnswer {
        shard,
        stage: QueryStage::Dense,
        target,
        rows: 5,
        elapsed: Duration::from_millis(40),
    });
}

fn counts(scope: &RequestScope) -> (u32, u32, u32, u32) {
    let c = scope.outcome().coverage;
    let (planned, complete) = (c.shards_planned, c.shards_complete);
    (planned, complete, c.shards_partial, c.shards_missing)
}

/// Shard 0's target reported 3 leaf shards and shard 1's 2; neither sent
/// a coverage of its own.
#[test]
fn a_shard_with_no_coverage_of_its_own_counts_the_leaves_its_target_reported() {
    let counted = |lose_kept: bool| {
        let scope = scope();
        scope.ledger.leaves_reported(A, 3);
        scope.ledger.leaves_reported(B, 2);
        let kept = KeptRow {
            id: 7,
            identity: None,
        };
        scope.lose(ShardLoss {
            shard: 0,
            stage: QueryStage::Dense,
            error: &Status::deadline_exceeded("slow"),
            target: A,
            rows: u64::from(lose_kept),
            retained: if lose_kept { vec![kept] } else { Vec::new() },
            elapsed: Duration::from_millis(40),
        });
        answered(&scope, 1, B);
        counts(&scope)
    };
    let kept = "kept rows: shard 0's leaves partial";
    assert_eq!(counted(true), (5, 2, 3, 0), "{kept}");
    let lost = "no rows: shard 0's leaves missing";
    assert_eq!(counted(false), (5, 2, 0, 3), "{lost}");
}

/// Two targets that each report the most leaf shards a count holds: the
/// sums stop at that count instead of wrapping or panicking.
#[test]
fn leaf_shards_that_overflow_a_count_sum_to_its_most() {
    let scope = scope();
    scope.ledger.leaves_reported(A, u32::MAX);
    scope.ledger.leaves_reported(B, u32::MAX);
    answered(&scope, 0, A);
    answered(&scope, 1, B);
    assert_eq!(counts(&scope), (u32::MAX, u32::MAX, 0, 0));
}
