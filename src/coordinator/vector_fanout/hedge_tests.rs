//! How a shard is decided from its two copies.

use super::*;

#[test]
fn a_pair_of_failures_degrades_only_when_both_may() {
    let away = Status::unavailable("away");
    let slow = Status::deadline_exceeded("slow");
    let refused = Status::permission_denied("no");
    let broken = Status::data_loss("bad page");
    let busy = Status::resource_exhausted("busy");
    assert_eq!(
        both_failed(1, &away, &busy).code(),
        tonic::Code::Unavailable
    );
    assert_eq!(
        both_failed(1, &busy, &busy).code(),
        tonic::Code::ResourceExhausted
    );
    for (primary, replica) in [(&away, &slow), (&slow, &away), (&slow, &slow)] {
        assert_eq!(
            both_failed(1, primary, replica).code(),
            tonic::Code::DeadlineExceeded
        );
    }
    assert_eq!(
        both_failed(1, &away, &refused).code(),
        tonic::Code::PermissionDenied
    );
    assert_eq!(both_failed(1, &broken, &away).code(), tonic::Code::DataLoss);
    assert_eq!(
        both_failed(1, &broken, &refused).code(),
        tonic::Code::DataLoss
    );
    let message = both_failed(4, &away, &slow).message().to_string();
    assert!(
        message.starts_with("shard 4: primary failed ("),
        "{message}"
    );
}

use crate::pb::QueryStatus::{Success, Warn};

fn done(status: crate::pb::QueryStatus) -> SearchShardDone {
    SearchShardDone {
        status: status as i32,
        ..Default::default()
    }
}

fn raised(legs: &[Leg]) -> RaisedBy {
    let raised = RaisedBy::default();
    for leg in legs {
        raised.note(*leg);
    }
    raised
}

/// A second copy the shard must be decided without.
async fn not_asked() -> LegDone {
    panic!("the second copy was awaited")
}

#[tokio::test]
async fn a_partial_answer_stands_unless_the_other_copy_raised_the_floor() {
    for leg in [Leg::Primary, Leg::Replica] {
        for raised_by in [raised(&[]), raised(&[leg])] {
            let first = (leg, Ok(done(Warn)));
            let answered = settle(1, &raised_by, first, not_asked()).await;
            let answered = answered.expect("the first answer is the shard's");
            assert_eq!(answered.by_replica, leg == Leg::Replica);
            assert_eq!(answered.done.status, Warn as i32);
        }
        let other_raised = raised(&[leg.other()]);
        let whole = settle(1, &other_raised, (leg, Ok(done(Success))), not_asked()).await;
        let whole = whole.expect("a complete answer holds the rows under any floor");
        assert_eq!(whole.by_replica, leg == Leg::Replica);
        // The other copy raised nothing against its own answer, whole or
        // partial, so it answers in place of the first.
        for second in [Success, Warn] {
            let first = (leg, Ok(done(Warn)));
            let answered = settle(1, &other_raised, first, async { Ok(done(second)) }).await;
            let answered = answered.expect("the other copy answers");
            assert_eq!(answered.by_replica, leg == Leg::Primary, "{leg:?}");
            assert_eq!(answered.done.status, second as i32);
            assert!(answered.primary_error.is_none(), "no copy failed");
        }
    }
}

#[tokio::test]
async fn a_shard_left_with_a_partial_answer_under_its_other_copys_floor_is_lost() {
    let lost = |decided: Result<ShardAnswered, Status>| decided.err().expect("the shard is lost");
    let both = raised(&[Leg::Primary, Leg::Replica]);
    let first = (Leg::Replica, Ok(done(Warn)));
    let error = lost(settle(4, &both, first, async { Ok(done(Warn)) }).await);
    assert_eq!(error.code(), tonic::Code::Unavailable);
    let told = "shard 4: one copy answered in part after the other shards pruned";
    assert!(error.message().starts_with(told), "{error}");

    // A primary that failed after its floor went up: its replica's partial
    // answer does not replace it, its complete one does.
    let primary = raised(&[Leg::Primary]);
    let slow = Status::deadline_exceeded("slow");
    let first = (Leg::Primary, Err(slow.clone()));
    let error = lost(settle(4, &primary, first, async { Ok(done(Warn)) }).await);
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(error.message().ends_with("other copy: slow"), "{error}");
    let first = (Leg::Primary, Err(slow));
    let answered = settle(4, &primary, first, async { Ok(done(Success)) }).await;
    let answered = answered.expect("the replica holds every row");
    assert!(answered.by_replica);
    let failed_over = answered.primary_error.expect("the primary's error");
    assert_eq!(failed_over.code(), tonic::Code::DeadlineExceeded);

    // The same with the copies exchanged, whichever ends first.
    let replica = raised(&[Leg::Replica]);
    let first = (Leg::Replica, Err(Status::unavailable("away")));
    let error = lost(settle(4, &replica, first, async { Ok(done(Warn)) }).await);
    assert_eq!(error.code(), tonic::Code::Unavailable);
    let first = (Leg::Primary, Ok(done(Warn)));
    let broken = async { Err(Status::data_loss("bad page")) };
    let error = lost(settle(4, &replica, first, broken).await);
    assert_eq!(
        error.code(),
        tonic::Code::DataLoss,
        "the failure keeps its code"
    );
}

#[tokio::test]
async fn failures_of_the_copies_are_decided_by_which_copy_failed() {
    let none = raised(&[]);
    let refused = (Leg::Primary, Err(Status::permission_denied("no")));
    let error = settle(1, &none, refused, not_asked()).await.err();
    let error = error.expect("a refusal is the shard's answer");
    assert_eq!(error.code(), tonic::Code::PermissionDenied);

    let first = (Leg::Replica, Err(Status::unavailable("away")));
    let answered = settle(1, &none, first, async { Ok(done(Success)) }).await;
    let answered = answered.expect("the primary answers");
    assert!(!answered.by_replica && answered.primary_error.is_none());

    for leg in [Leg::Primary, Leg::Replica] {
        let (first, second) = match leg {
            Leg::Primary => ("of the primary", "of the replica"),
            Leg::Replica => ("of the replica", "of the primary"),
        };
        let first = (leg, Err(Status::unavailable(first)));
        let second = async move { Err(Status::deadline_exceeded(second)) };
        let error = settle(1, &none, first, second).await.err();
        let error = error.expect("both copies failed");
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        let message = error.message();
        let primary = message.find("of the primary").expect("the primary's error");
        let replica = message.find("of the replica").expect("the replica's error");
        assert!(
            message.starts_with("shard 1: primary failed ("),
            "{message}"
        );
        assert!(primary < replica, "{leg:?}: {message}");
    }
}
