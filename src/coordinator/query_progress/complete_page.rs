//! Which pages a cursor may start from and continue onto.

use tonic::Status;

use crate::pb::{QueryIssueReason, QueryResponse, QueryStatus};

/// A cursor continues a complete answer only. A page that is not one is
/// refused when it was asked for with a cursor, and carries no cursor to
/// the page after it. Two warnings leave a page complete. One of which a
/// replica gave a part before its primary did: the cursor names the versions
/// of the copies that were read, and the next page is refused when it reads
/// others. And one for which a shard skipped a wider graph walk: every shard
/// answered, and the page says which rows may be missing as any walk's may.
pub(super) fn continue_only_a_complete_answer(
    resumed: bool,
    response: &mut QueryResponse,
) -> Result<(), Status> {
    use QueryIssueReason::{ReplicaAnswered, WideningSkipped};
    let issues = &response.issues;
    let is_complete = match response.status() {
        QueryStatus::Success => true,
        QueryStatus::Warn => {
            let whole = |it: &crate::pb::QueryIssue| {
                [ReplicaAnswered, WideningSkipped].contains(&it.reason())
            };
            !issues.is_empty() && issues.iter().all(whole)
        }
        _ => false,
    };
    if is_complete {
        return Ok(());
    }
    if resumed {
        return Err(Status::failed_precondition(
            "a cursor continues only a complete answer, and this page is not one; restart from \
             the first page",
        ));
    }
    response.next_cursor.clear();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::QueryIssue;

    fn page(reasons: &[QueryIssueReason]) -> QueryResponse {
        let issue = |reason: &QueryIssueReason| QueryIssue {
            reason: *reason as i32,
            shard: Some(0),
            ..Default::default()
        };
        let status = match reasons {
            [] => QueryStatus::Success,
            _ => QueryStatus::Warn,
        };
        QueryResponse {
            status: status as i32,
            issues: reasons.iter().map(issue).collect(),
            next_cursor: "next".into(),
            ..Default::default()
        }
    }

    /// A shard that skipped its wider walk answered in full: the page it is
    /// in goes on to the next and may be reached by a cursor, as one a
    /// replica answered does. A lost shard ends the pages.
    #[test]
    fn a_page_with_a_skipped_wider_walk_is_complete() {
        use QueryIssueReason::{ReplicaAnswered, ShardTimeout, WideningSkipped};
        let complete: [&[QueryIssueReason]; 4] = [
            &[],
            &[WideningSkipped],
            &[ReplicaAnswered],
            &[WideningSkipped, ReplicaAnswered, WideningSkipped],
        ];
        for reasons in complete {
            for resumed in [false, true] {
                let mut page = page(reasons);
                continue_only_a_complete_answer(resumed, &mut page).unwrap();
                assert_eq!(page.next_cursor, "next", "{reasons:?}");
            }
        }
        for reasons in [&[ShardTimeout][..], &[WideningSkipped, ShardTimeout]] {
            let mut first = page(reasons);
            continue_only_a_complete_answer(false, &mut first).unwrap();
            assert_eq!(first.next_cursor, "", "{reasons:?}");
            let refused = continue_only_a_complete_answer(true, &mut page(reasons));
            let refused = refused.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        }
    }
}
