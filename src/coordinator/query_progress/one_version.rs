//! A search whose calls all read the versions pinned at its start.

use std::future::Future;

use super::*;

impl CoordinatorServiceImpl {
    /// The answer of `search` over the versions pinned here, for a search that
    /// reads a shard more than once and compares none of the reads itself. It
    /// takes no row from a shard that `mask` rules out.
    ///
    /// When a shard names no rows, the versions are read again at the end. Rows
    /// numbered anew under the search, or changed under one that names none, are
    /// pinned again once.
    pub(in crate::coordinator) async fn at_one_version<T, Attempt>(
        &self,
        mask: Option<&crate::placement::ShardMask>,
        search: impl Fn(Self) -> Attempt,
    ) -> Result<T, Status>
    where
        Attempt: Future<Output = Result<T, Status>>,
    {
        let mut last = false;
        loop {
            let (pinned, reads) = self.pin_whole_read(mask).await?;
            // Beside a relay the identities of the hits are refused in words of
            // their own when a shard moved.
            let again = |error: &Status| {
                is_stale_stats(error)
                    || !pinned.reads_at_pin && error.code() == tonic::Code::FailedPrecondition
            };
            let answer = match search(pinned.clone()).await {
                Ok(answer) => {
                    let whole = pinned.check_whole_read(mask, &reads).await;
                    whole.map(|()| answer)
                }
                refused => refused,
            };
            match answer {
                Err(error) if !last && again(&error) => last = true,
                answered => return answered,
            }
        }
    }
}
