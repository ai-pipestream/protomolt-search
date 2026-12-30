//! What a relay that lost a child tells a parent that asked for a whole answer: for how
//! many shards it could answer without that child. The parent may have a copy of the
//! relay, and takes the one that has more.

use tonic::{Request, Status};

use crate::coordinator::{CoordinatorServiceImpl, Refused};
use crate::query_status::{lacks_a_child_status, may_lack_a_child, shards_left};

use super::first_reads::SaysWhatItLacks;

/// The error of a read that a child failed, by what the read's other calls answered. A
/// child that is still silent after the time a version check gets has nothing left.
pub(super) async fn after_a_read<T: SaysWhatItLacks>(
    relaying: &CoordinatorServiceImpl,
    refused: Refused<T>,
) -> Status {
    if !may_lack_a_child(&refused.error) {
        return refused.error;
    }
    let below = |mut share: T| share.take_told().0.map_or(1, |it| it.shards_planned);
    let mut left = shards_left(&refused.error);
    let answers = refused.answers.into_iter();
    left += answers.map(|(_, share)| below(share)).sum::<u32>();
    let until = relaying.version_check_deadline();
    for call in refused.waiting {
        left += match tokio::time::timeout_at(until, call).await {
            Ok(Ok((_, Ok(share)))) => below(share),
            Ok(Ok((_, Err(error)))) => shards_left(&error),
            Ok(Err(_)) | Err(_) => 0,
        };
    }
    lacks_a_child_status(refused.error, left)
}

/// `error` of a scan, which its request records. A scan's other children may still have
/// long to go, so each is asked how it is, and has the time a version check gets.
pub(super) async fn after_a_scan(relaying: &CoordinatorServiceImpl, error: Status) -> Status {
    let failed = relaying.children_that_failed_a_whole_answer();
    without_children(relaying, &failed, error).await
}

/// `error` of the `failed` children, with what the others still answer for.
pub(super) async fn without_children(
    relaying: &CoordinatorServiceImpl,
    failed: &[usize],
    error: Status,
) -> Status {
    if failed.is_empty() || !may_lack_a_child(&error) {
        return error;
    }
    let mut asked = tokio::task::JoinSet::new();
    for (child, addr) in relaying.node_addresses().iter().enumerate() {
        if failed.contains(&child) || relaying.shard_lost(child) {
            continue;
        }
        let Ok(mut link) = relaying.node_client(addr) else {
            continue;
        };
        let request = Request::new(crate::pb::GetVectorBackendRequest {
            allow_partial_results: true,
            ..relaying.backend_request_of(child)
        });
        asked.spawn(async move { link.get_vector_backend(request).await });
    }
    let until = relaying.version_check_deadline();
    let mut left = shards_left(&error);
    while let Ok(Some(answer)) = tokio::time::timeout_at(until, asked.join_next()).await {
        if let Ok(Ok(share)) = answer {
            let coverage = share.into_inner().coverage;
            left += coverage.map_or(1, |it| it.shards_complete);
        }
    }
    lacks_a_child_status(error, left)
}
