//! Errors that stand for both copies of a shard, and those of a relay that could answer
//! for the nodes it has left.

use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Status};

use super::{may_degrade, shard_code, shard_reason};
use crate::stats_identity::REFUSAL_REASON_HEADER;

/// The [`REFUSAL_REASON_HEADER`] value of a relay that lost a node below it and was
/// asked for a whole answer.
const LACKS_A_CHILD_REASON: &str = "relay-lacks-a-child";

/// Beside [`LACKS_A_CHILD_REASON`]: how many shards the relay still has.
const SHARDS_LEFT_HEADER: &str = "psearch-shards-left";

/// One of the two copies of a shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ShardCopy {
    Primary,
    Replica,
}

/// Whether an answer may go on without the node below a relay that failed with
/// `error`. Not when that has a reason of its own.
pub(crate) fn may_lack_a_child(error: &Status) -> bool {
    let reason = error.metadata().get(REFUSAL_REASON_HEADER);
    reason.is_none_or(|reason| reason == LACKS_A_CHILD_REASON) && may_degrade(shard_reason(error))
}

/// `error` of a node below a relay, which [`may_lack_a_child`], for a parent that asked
/// for a whole answer. It tells that the relay answers for its `left` other shards if
/// the parent takes that. One that has none left gives no reason.
pub(crate) fn lacks_a_child_status(error: Status, left: u32) -> Status {
    let mut metadata: MetadataMap = error.metadata().clone();
    if left > 0 {
        let reason = MetadataValue::from_static(LACKS_A_CHILD_REASON);
        metadata.insert(REFUSAL_REASON_HEADER, reason);
        metadata.insert(SHARDS_LEFT_HEADER, left.into());
    } else {
        metadata.remove(REFUSAL_REASON_HEADER);
        metadata.remove(SHARDS_LEFT_HEADER);
    }
    Status::with_metadata(shard_code(&error), error.message(), metadata)
}

/// How many shards the relay that refused with `error` could still answer for, none when
/// it doesn't say.
pub(crate) fn shards_left(error: &Status) -> u32 {
    let metadata = error.metadata();
    let reason = metadata.get(REFUSAL_REASON_HEADER);
    let lacks_a_child = reason.is_some_and(|reason| reason == LACKS_A_CHILD_REASON);
    let left = metadata.get(SHARDS_LEFT_HEADER);
    let left = left
        .filter(|_| lacks_a_child)
        .and_then(|left| left.to_str().ok());
    left.and_then(|left| left.parse().ok()).unwrap_or(0)
}

/// The copy that could answer for more shards, and for how many, when `error` came from
/// [`both_failed`]. None when neither could.
pub(crate) fn copy_with_shards_left(error: &Status) -> Option<(ShardCopy, u32)> {
    let source = std::error::Error::source(error)?;
    source.downcast_ref::<BothCopies>()?.left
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
    let left = match (shards_left(primary), shards_left(replica)) {
        (0, 0) => None,
        (primary, replica) if primary >= replica => Some((ShardCopy::Primary, primary)),
        (_, replica) => Some((ShardCopy::Replica, replica)),
    };
    both.set_source(std::sync::Arc::new(BothCopies { left }));
    both
}

/// The source of an error that stands for both copies of a shard.
#[derive(Debug)]
struct BothCopies {
    /// The copy that is a relay with shards left below it, the one with more of them,
    /// and how many.
    left: Option<(ShardCopy, u32)>,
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
