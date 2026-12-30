//! A column that only a shard the filter rules out has is a column all the same,
//! though none of the shards that answered knows it.

use std::future::Future;

use super::*;

impl CoordinatorServiceImpl {
    /// The answer of `search`, which refuses a column that no shard it asks
    /// knows. When the filter ruled shards out of those, it runs once more with
    /// every shard asked: that costs time only where the search would be refused.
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
            scope.is_some_and(|scope| scope.ruled_shards_out())
        };
        match answer {
            Err(error) if error.code() == tonic::Code::InvalidArgument && ruled_out() => {
                self.forget_dropped_run();
                let everywhere = Self {
                    asks_every_shard: true,
                    ..self.clone()
                };
                Box::pin(search(everywhere)).await
            }
            answer => answer,
        }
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
