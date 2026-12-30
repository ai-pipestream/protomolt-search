//! Errors that stand for both copies of a shard, and those of a relay that could answer
//! for the nodes it has left.

use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Status};

use super::{may_degrade, shard_code, shard_reason};
use crate::stats_identity::REFUSAL_REASON_HEADER;

/// The [`REFUSAL_REASON_HEADER`] value of a relay that lost a node below it and was
/// asked for a whole answer.
const LACKS_A_CHILD_REASON: &str = "relay-lacks-a-child";

/// One of the two copies of a shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ShardCopy {
    Primary,
    Replica,
}

/// `error` of a node below a relay, for a parent that asked for a whole answer. It
/// tells that the relay answers for its other nodes if the parent takes that. An error
/// that no answer may go on without stays as it is, and so does one with a reason.
pub(crate) fn lacks_a_child_status(error: Status) -> Status {
    let has_reason = error.metadata().contains_key(REFUSAL_REASON_HEADER);
    if has_reason || !may_degrade(shard_reason(&error)) {
        return error;
    }
    let mut metadata: MetadataMap = error.metadata().clone();
    let reason = MetadataValue::from_static(LACKS_A_CHILD_REASON);
    metadata.insert(REFUSAL_REASON_HEADER, reason);
    Status::with_metadata(shard_code(&error), error.message(), metadata)
}

fn lacks_a_child(error: &Status) -> bool {
    let reason = error.metadata().get(REFUSAL_REASON_HEADER);
    reason.is_some_and(|reason| reason == LACKS_A_CHILD_REASON)
}

/// The copy that could answer for a part of its shards, when `error` came from
/// [`both_failed`].
pub(crate) fn copy_that_lacks_a_child(error: &Status) -> Option<ShardCopy> {
    let source = std::error::Error::source(error)?;
    source.downcast_ref::<BothCopies>()?.lacks_a_child
}

/// The error of a shard whose primary and replica both failed. A failure
/// that must fail the query keeps its code, so pairing it with an absent
/// peer cannot turn it into one an answer may go on without. Of two
/// failures an answer may go on without, a timeout is the shard's: a copy
/// of it was still being waited for when the shard timeout ran out. Two
/// copies that were both too busy leave the shard too busy.
pub fn both_failed(shard: u32, primary: &Status, replica: &Status) -> Status {
    let pair = [primary, replica];
    let fatal = pair
        .into_iter()
        .find(|status| !may_degrade(shard_reason(status)));
    let timed_out = pair
        .into_iter()
        .any(|status| status.code() == Code::DeadlineExceeded);
    let busy = Code::ResourceExhausted;
    let code = match fatal {
        Some(fatal) => shard_code(fatal),
        None if timed_out => Code::DeadlineExceeded,
        None if primary.code() == busy && replica.code() == busy => busy,
        None => Code::Unavailable,
    };
    let mut both = Status::new(
        code,
        format!("shard {shard}: primary failed ({primary}); replica failed ({replica})"),
    );
    let lacks_a_child = match (lacks_a_child(primary), lacks_a_child(replica)) {
        (true, _) => Some(ShardCopy::Primary),
        (_, true) => Some(ShardCopy::Replica),
        _ => None,
    };
    both.set_source(std::sync::Arc::new(BothCopies { lacks_a_child }));
    both
}

/// The source of an error that stands for both copies of a shard.
#[derive(Debug)]
struct BothCopies {
    /// The copy that is a relay and only lacks a node below it.
    lacks_a_child: Option<ShardCopy>,
}

impl std::fmt::Display for BothCopies {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("both copies of the shard failed")
    }
}

impl std::error::Error for BothCopies {}

/// Whether `error` came from [`both_failed`], so no copy is left to ask.
pub(crate) fn is_of_both_copies(error: &Status) -> bool {
    std::error::Error::source(error).is_some_and(|source| source.is::<BothCopies>())
}
