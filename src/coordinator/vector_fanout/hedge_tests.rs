//! How a shard is decided from its two copies.

use std::future::Future;

use tokio::time::Instant;

use super::*;
use crate::coordinator::request_scope::awaited_until;
use crate::query_status::is_of_both_copies;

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

const SHARD_TIMEOUT: Duration = Duration::from_secs(5);

fn done(status: crate::pb::QueryStatus) -> SearchShardDone {
    SearchShardDone {
        status: status as i32,
        ..Default::default()
    }
}

/// `attempt` at the copies of shard 4 until the shard timeout.
async fn until(
    failed: &Arc<FailedCopy>,
    attempt: impl Future<Output = Result<ShardAnswered, Status>>,
) -> Result<ShardAnswered, Status> {
    let deadline = Instant::now() + SHARD_TIMEOUT;
    awaited_until((deadline, None), attempt, late(4, failed)).await
}

/// A second copy the shard must be decided without.
async fn not_asked() -> LegDone {
    panic!("the second copy was awaited")
}

#[tokio::test]
async fn the_first_answer_is_the_shards_whole_or_partial() {
    for leg in [Leg::Primary, Leg::Replica] {
        for status in [Success, Warn] {
            let first = (leg, Ok(done(status)));
            let answered = settle(1, &FailedCopy::default(), first, not_asked()).await;
            let answered = answered.expect("the first answer is the shard's");
            assert_eq!(answered.leg(), leg);
            assert_eq!(answered.done.status, status as i32);
            assert!(answered.other_error.is_none(), "no copy failed");
        }
    }
}

#[tokio::test]
async fn failures_of_the_copies_are_decided_by_which_copy_failed() {
    let by = &FailedCopy::default();
    let refused = (Leg::Primary, Err(Status::permission_denied("no")));
    let error = settle(1, by, refused, not_asked()).await.err();
    let error = error.expect("a refusal is the shard's answer");
    assert_eq!(error.code(), tonic::Code::PermissionDenied);

    // A replica that fails first, a refusal included, leaves the shard to
    // its primary.
    for failure in [Status::unavailable("away"), Status::permission_denied("no")] {
        let first = (Leg::Replica, Err(failure));
        let answered = settle(1, by, first, async { Ok(done(Success)) }).await;
        let answered = answered.expect("the primary answers");
        assert_eq!(answered.leg(), Leg::Primary);
        assert!(answered.primary_error().is_none(), "the primary answered");
    }

    let first = (Leg::Primary, Err(Status::unavailable("away")));
    let answered = settle(1, by, first, async { Ok(done(Warn)) }).await;
    let answered = answered.expect("the replica answers for the primary");
    assert_eq!(answered.leg(), Leg::Replica);
    let failed_over = answered.primary_error().expect("the primary's error");
    assert_eq!(failed_over.message(), "away");

    for leg in [Leg::Primary, Leg::Replica] {
        let (first, second) = match leg {
            Leg::Primary => ("of the primary", "of the replica"),
            Leg::Replica => ("of the replica", "of the primary"),
        };
        let first = (leg, Err(Status::unavailable(first)));
        let second = async move { Err(Status::deadline_exceeded(second)) };
        let error = settle(1, by, first, second).await.err();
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

#[tokio::test(start_paused = true)]
async fn a_copy_still_silent_at_the_shard_timeout_does_not_replace_the_other_copys_error() {
    let silent = std::future::pending::<LegDone>;
    let ended = |first: (Leg, LegDone)| async move {
        let failed = Arc::new(FailedCopy::default());
        let attempt = settle(4, &failed, first, silent());
        let ended = until(&failed, attempt).await;
        ended.err().expect("neither copy answered")
    };
    for leg in [Leg::Primary, Leg::Replica] {
        let started = Instant::now();
        let error = ended((leg, Err(Status::data_loss("bad page")))).await;
        assert_eq!(started.elapsed(), SHARD_TIMEOUT, "{leg:?}");
        assert_eq!(error.code(), tonic::Code::DataLoss, "{leg:?}: {error}");
        let message = error.message();
        let failed = message.find("bad page").expect("the copy that failed");
        let late = "shard 4 exceeded the shard timeout";
        let late = message.find(late).expect("the copy that was silent");
        assert_eq!(failed < late, leg == Leg::Primary, "{leg:?}: {message}");
    }
    let error = ended((Leg::Primary, Err(Status::unavailable("away")))).await;
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");

    // A shard neither of whose copies said anything has timed out, no more.
    let failed = Arc::new(FailedCopy::default());
    let nothing = std::future::pending::<Result<ShardAnswered, Status>>();
    let error = until(&failed, nothing).await;
    let error = error.err().expect("the shard timeout ends the wait");
    assert_eq!(error.message(), shard_timed_out(4).message());

    // When both were asked, both have.
    let failed = Arc::new(FailedCopy::default());
    failed.both_awaited();
    let nothing = std::future::pending::<Result<ShardAnswered, Status>>();
    let error = until(&failed, nothing).await;
    let error = error.err().expect("the shard timeout ends the wait");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(is_of_both_copies(&error), "{error}");
}

#[test]
fn a_copy_asked_alone_weighs_its_failure_with_the_one_its_other_copy_gave() {
    let slow = || Err(Status::deadline_exceeded("slow"));
    let broken = || Some(Status::data_loss("bad page"));
    let error = alone(4, (Leg::Replica, slow()), broken()).err();
    let error = error.expect("both copies failed");
    assert_eq!(error.code(), tonic::Code::DataLoss);
    let told = "shard 4: primary failed (";
    assert!(error.message().starts_with(told), "{error}");
    let primary = error.message().find("bad page").expect("the primary's");
    let replica = error.message().find("slow").expect("the replica's");
    assert!(primary < replica, "{error}");

    let error = alone(4, (Leg::Primary, slow()), broken()).err();
    let error = error.expect("both copies failed");
    assert_eq!(error.code(), tonic::Code::DataLoss);
    let primary = error.message().find("slow").expect("the primary's");
    let replica = error.message().find("bad page").expect("the replica's");
    assert!(primary < replica, "{error}");

    let error = alone(4, (Leg::Primary, slow()), None).err();
    let error = error.expect("the only copy asked failed");
    assert_eq!(error.message(), "slow", "its error is the shard's");

    let answered = alone(4, (Leg::Replica, Ok(done(Success))), broken());
    let answered = answered.expect("the replica answers");
    let failed_over = answered.primary_error().expect("the primary's error");
    assert_eq!(failed_over.code(), tonic::Code::DataLoss);
    let answered = alone(4, (Leg::Primary, Ok(done(Success))), broken());
    let answered = answered.expect("the primary answers");
    assert!(answered.primary_error().is_none(), "no failover");
}
