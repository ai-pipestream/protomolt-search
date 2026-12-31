//! The parts of a write that went to several shards, and what the client hears when some
//! of them failed.

use tonic::{Code, Status};

use super::written_shards::write_failed;
use crate::pb::shard_write_outcome::Outcome;
use crate::pb::{IngestMappedResponse, RoutedShardIngest, RoutedWriteFailure, ShardWriteOutcome};
use crate::write_outcome::{has_stored_nothing, routed_write_failed, Wording};

/// What one shard got of a write, and how it answered.
pub(super) struct Part {
    pub(super) shard: usize,
    pub(super) addr: String,
    pub(super) answer: Result<IngestMappedResponse, Status>,
}

/// What each of the `parts`, which are in shard order, has stored, or the error for the
/// client if one failed.
///
/// A client sends the whole write again if the code invites it. So such a code goes on only
/// if no shard has stored any of it, because the others would store their part twice.
pub(super) fn stored_by_all(parts: Vec<Part>) -> Result<Vec<RoutedShardIngest>, Status> {
    if parts.iter().any(|part| part.answer.is_err()) {
        return Err(failure_of(&parts));
    }
    let stored = |part: Part| {
        let answer = part.answer?;
        Ok(RoutedShardIngest {
            shard: part.shard as u32,
            addr: part.addr,
            added: answer.added,
            parents: answer.parents,
            first_id: answer.first_id,
            already_stored: answer.already_stored,
        })
    };
    parts.into_iter().map(stored).collect()
}

fn failure_of(parts: &[Part]) -> Status {
    let failed = || {
        parts.iter().filter_map(|part| {
            let error = part.answer.as_ref().err()?;
            Some((part, error))
        })
    };
    let lasting = failed().find(|(_, error)| !invites_resending(error.code()));
    let (part, error) = lasting
        .or_else(|| failed().next())
        .expect("a part has failed");
    let outcomes: Vec<_> = parts.iter().map(outcome_of).collect();
    let nothing_is_stored = outcomes
        .iter()
        .all(|it| it.outcome() == Outcome::NothingStored);
    let code = if invites_resending(error.code()) && !nothing_is_stored {
        Code::FailedPrecondition
    } else {
        error.code()
    };
    let shown = write_failed(part.shard, &part.addr, error.clone());
    let words = Wording {
        cause: shown.message().into(),
        outcome: in_words(&outcomes, nothing_is_stored, |shards| {
            let shards: Vec<_> = shards.iter().map(u32::to_string).collect();
            shards.join(", ")
        }),
        short_outcome: in_words(&outcomes, nothing_is_stored, |shards| {
            format!("{} of {}", shards.len(), parts.len())
        }),
    };
    routed_write_failed(error, code, &words, RoutedWriteFailure { shards: outcomes })
}

/// Whether clients send a call again that failed with `code`.
fn invites_resending(code: Code) -> bool {
    matches!(
        code,
        Code::Unavailable | Code::Aborted | Code::ResourceExhausted
    )
}

fn outcome_of(part: &Part) -> ShardWriteOutcome {
    let mut told = ShardWriteOutcome {
        shard: part.shard as u32,
        addr: part.addr.clone(),
        ..Default::default()
    };
    match &part.answer {
        Ok(answer) => {
            told.set_outcome(Outcome::Stored);
            told.added = answer.added;
            told.parents = answer.parents;
            told.first_id = answer.first_id;
            told.already_stored = answer.already_stored;
        }
        Err(error) => {
            told.set_outcome(if has_stored_nothing(error) {
                Outcome::NothingStored
            } else {
                Outcome::Unknown
            });
            told.code = error.code() as u32;
            told.message = error.message().into();
        }
    }
    told
}

fn in_words(
    outcomes: &[ShardWriteOutcome],
    nothing_is_stored: bool,
    name: impl Fn(&[u32]) -> String,
) -> String {
    if nothing_is_stored {
        return "No shard has stored any of this write".into();
    }
    let with = |outcome: Outcome, what: &str| {
        let of_it = outcomes.iter().filter(|it| it.outcome() == outcome);
        let shards: Vec<_> = of_it.map(|it| it.shard).collect();
        (!shards.is_empty()).then(|| format!("{what}: {}", name(&shards)))
    };
    let lists = [
        with(Outcome::Stored, "shards that have stored their part"),
        with(Outcome::NothingStored, "shards that have stored nothing"),
        with(Outcome::Unknown, "shards of which it is not known"),
    ];
    let lists: Vec<_> = lists.into_iter().flatten().collect();
    format!(
        "Sending the whole write again would add the documents twice that are stored ({})",
        lists.join("; ")
    )
}

#[cfg(test)]
#[path = "write_parts_tests.rs"]
mod tests;
