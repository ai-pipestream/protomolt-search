//! A column that only a shard the filter rules out has is a column all the same,
//! though none of the shards that answered knows it.

use std::future::Future;

use super::*;

impl CoordinatorServiceImpl {
    /// The answer of `search`, which refuses a column that no shard it asks
    /// knows. When the filter ruled shards out of those, or a relay may have
    /// done so with its children, it runs once more with every one asked: that
    /// costs time only where the search would be refused.
    pub(super) async fn knowing_every_column<T, Attempt>(
        &self,
        search: impl Fn(Self) -> Attempt,
    ) -> Result<T, Status>
    where
        Attempt: Future<Output = Result<T, Status>>,
    {
        let answer = Box::pin(search(self.clone())).await;
        let ruled_out = || {
            let scope = self.request_scope.as_ref();
            scope.is_some_and(|scope| scope.ruled_shards_out()) || self.may_have_relays()
        };
        match answer {
            Err(error) if error.code() == tonic::Code::InvalidArgument && ruled_out() => {
                self.forget_dropped_run();
                Box::pin(search(self.clone().asking_every_shard(true))).await
            }
            answer => answer,
        }
    }

    /// This request, with every shard asked if `every`, whatever its filter rules
    /// out. A relay asks its children the same way.
    pub(crate) fn asking_every_shard(self, every: bool) -> Self {
        Self {
            asks_every_shard: every,
            ..self
        }
    }

    /// Whether a shard may be a relay: one that never told a version, or told one
    /// that names no rows, as a relay does.
    fn may_have_relays(&self) -> bool {
        (0..self.node_addrs.len()).any(|shard| {
            let version = self.stats_cache.last_version(shard);
            version.and_then(|version| version.as_of()).is_none()
        })
    }

    /// `result`, unless every shard was asked, those that answered do not know a
    /// column, and one is `away` that may: then that shard's error.
    pub(super) fn known_without<T>(
        &self,
        result: Result<T, Status>,
        away: Option<Status>,
    ) -> Result<T, Status> {
        match (result, away) {
            (Err(error), Some(away))
                if self.asks_every_shard && error.code() == tonic::Code::InvalidArgument =>
            {
                Err(away)
            }
            (result, _) => result,
        }
    }
}
