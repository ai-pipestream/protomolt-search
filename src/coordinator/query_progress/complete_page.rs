//! Which pages a cursor may start from and continue onto.

use tonic::Status;

use crate::pb::{QueryIssueReason, QueryResponse, QueryStatus};

/// A cursor continues a complete answer only. A page that is not one is
/// refused when it was asked for with a cursor, and carries no cursor to
/// the page after it. Three warnings leave a page complete. One of which a
/// replica gave a part before its primary did: the cursor names the versions
/// of the copies that were read, and the next page is refused when it reads
/// others. One for which a shard skipped a wider graph walk: every shard
/// answered, and the page says which rows may be missing as any walk's may.
/// A page's walk went to the depth asked: a page is a Query API search,
/// which prunes under no floor and so never pauses a first beam (the
/// streamed `SEEDED_CAP` of a `SearchRequest`, which carries no cursor).
/// And one that says the page's deeper search found rows before its cursor:
/// the page holds the rows after the cursor all the same, and a list that
/// ended there would hide the rows that follow.
pub(super) fn continue_only_a_complete_answer(
    resumed: bool,
    response: &mut QueryResponse,
) -> Result<(), Status> {
    if is_complete(response.status(), &response.issues) {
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

/// Whether an answer with this status and these issues is a complete one.
fn is_complete(status: QueryStatus, issues: &[crate::pb::QueryIssue]) -> bool {
    use QueryIssueReason::{ReplicaAnswered, RowsBeforeCursor, WideningSkipped};
    match status {
        QueryStatus::Success => true,
        QueryStatus::Warn => {
            let whole = |it: &crate::pb::QueryIssue| {
                [ReplicaAnswered, WideningSkipped, RowsBeforeCursor].contains(&it.reason())
            };
            !issues.is_empty() && issues.iter().all(whole)
        }
        _ => false,
    }
}

impl crate::coordinator::CoordinatorServiceImpl {
    /// Whether the run of this request that just ended gave a complete
    /// answer, as far as the request has recorded: the kind a cursor
    /// continues. Outside a request nothing is recorded against it.
    pub(crate) fn run_is_complete(&self) -> bool {
        self.request_scope.as_ref().is_none_or(|scope| {
            let outcome = scope.outcome();
            scope.require_an_answer().is_ok() && is_complete(outcome.status, &outcome.issues)
        })
    }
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
    /// replica answered does, and one whose search found rows before its
    /// cursor. A lost shard ends the pages.
    #[test]
    fn a_page_with_a_skipped_wider_walk_is_complete() {
        use QueryIssueReason::{ReplicaAnswered, RowsBeforeCursor, ShardTimeout, WideningSkipped};
        let complete: [&[QueryIssueReason]; 6] = [
            &[],
            &[WideningSkipped],
            &[ReplicaAnswered],
            &[RowsBeforeCursor],
            &[WideningSkipped, ReplicaAnswered, WideningSkipped],
            &[RowsBeforeCursor, WideningSkipped, ReplicaAnswered],
        ];
        for reasons in complete {
            for resumed in [false, true] {
                let mut page = page(reasons);
                continue_only_a_complete_answer(resumed, &mut page).unwrap();
                assert_eq!(page.next_cursor, "next", "{reasons:?}");
            }
        }
        let lost: [&[QueryIssueReason]; 3] = [
            &[ShardTimeout],
            &[WideningSkipped, ShardTimeout],
            &[RowsBeforeCursor, ShardTimeout],
        ];
        for reasons in lost {
            let mut first = page(reasons);
            continue_only_a_complete_answer(false, &mut first).unwrap();
            assert_eq!(first.next_cursor, "", "{reasons:?}");
            let refused = continue_only_a_complete_answer(true, &mut page(reasons));
            let refused = refused.unwrap_err();
            assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        }
    }
}
