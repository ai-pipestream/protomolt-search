//! A search whose calls all read the versions pinned at its start, and the pin itself.

use std::future::Future;

use super::read_versions::VersionsRead;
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

    /// This request pinned at `versions`, as if every shard had told them.
    pub(super) fn at_versions(&self, versions: &[(String, StatsClaim)]) -> Self {
        let shards = versions.len();
        let told = VersionsRead {
            versions: versions.to_vec(),
            unheard: vec![false; shards],
            prefixes: vec![None; shards],
        };
        self.pinned_at(told).0
    }

    /// This request pinned at what `read` told.
    pub(super) fn pinned_at(&self, read: VersionsRead) -> (Self, Vec<(String, StatsClaim)>) {
        let mut reads = read.versions;
        let mut pinned = self.clone();
        let silent = reads.iter_mut().zip(read.unheard).enumerate();
        let kept = silent.map(|(shard, ((_, claim), unheard))| {
            unheard.then(|| self.remembered_counts(shard, claim))
        });
        pinned.unheard = Some(Arc::new(kept.collect()));
        pinned.prefix_lookups = Arc::new(self.prefix_lookups.answered(read.prefixes));
        pinned.node_addrs = reads.iter().map(|(address, _)| address.clone()).collect();
        pinned.replica_addrs.clear();
        pinned.query_read_versions =
            Some(Arc::new(reads.iter().map(|(_, claim)| *claim).collect()));
        (pinned, reads)
    }
}
