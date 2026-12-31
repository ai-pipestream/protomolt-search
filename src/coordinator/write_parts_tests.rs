use super::*;
use crate::write_outcome::{nothing_stored, routed_write_failure};

fn stored() -> Result<IngestMappedResponse, Status> {
    Ok(IngestMappedResponse {
        added: 3,
        parents: 2,
        first_id: 10,
        ..Default::default()
    })
}

/// The error of a write whose shards answered like this, and what it says of each.
fn error_of(answers: Vec<Result<IngestMappedResponse, Status>>) -> (Status, Vec<Outcome>) {
    let part = |(shard, answer)| Part {
        shard,
        addr: format!("node-{shard}"),
        answer,
    };
    let parts = answers.into_iter().enumerate().map(part).collect();
    let error = stored_by_all(parts).unwrap_err();
    let told = routed_write_failure(&error).unwrap().shards;
    let outcomes = told.iter().map(ShardWriteOutcome::outcome).collect();
    (error, outcomes)
}

#[test]
fn a_write_is_sent_again_only_if_no_shard_has_any_of_it() {
    use Outcome::{NothingStored, Stored, Unknown};
    for refusal in [
        Status::unavailable("it moves"),
        Status::aborted("it is busy"),
        Status::resource_exhausted("it has no room"),
    ] {
        let clean = || Err(nothing_stored(refusal.clone()));
        let broken = || Err(refusal.clone());
        let codes = |answers| {
            let (error, outcomes) = error_of(answers);
            (error.code(), outcomes)
        };
        let again = refusal.code();
        let not_again = Code::FailedPrecondition;
        assert_eq!(codes(vec![clean()]), (again, vec![NothingStored]));
        assert_eq!(
            codes(vec![clean(), clean()]),
            (again, vec![NothingStored, NothingStored])
        );
        assert_eq!(
            codes(vec![stored(), clean()]),
            (not_again, vec![Stored, NothingStored])
        );
        assert_eq!(
            codes(vec![clean(), broken()]),
            (not_again, vec![NothingStored, Unknown])
        );
        assert_eq!(codes(vec![broken()]), (not_again, vec![Unknown]));
    }
}

#[test]
fn an_error_that_lasts_goes_before_one_that_passes() {
    let passes = Err(nothing_stored(Status::unavailable("it moves")));
    let lasts = Err(Status::invalid_argument("no such column"));
    let (error, _) = error_of(vec![passes, stored(), lasts]);
    assert_eq!(error.code(), Code::InvalidArgument);
    let message = error.message();
    assert!(
        message.starts_with("shard 2 (node-2): no such column"),
        "{message}"
    );
    for list in ["their part: 1", "nothing: 0", "not known: 2"] {
        assert!(message.contains(list), "{message}");
    }
}

#[test]
fn the_error_says_where_the_stored_part_is() {
    let refused = Err(nothing_stored(Status::unavailable("it moves")));
    let (error, _) = error_of(vec![stored(), refused]);
    let told = routed_write_failure(&error).unwrap().shards;
    assert_eq!(told[0].addr, "node-0");
    assert_eq!(
        (told[0].added, told[0].parents, told[0].first_id),
        (3, 2, 10)
    );
    assert_eq!(told[1].code, Code::Unavailable as u32);
    assert_eq!(told[1].message, "it moves");
}
