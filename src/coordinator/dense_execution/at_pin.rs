//! The shards' vector backends, asked for while a query pins its versions.
//!
//! A query with a dense leaf plans against what every shard says of its
//! vector backend. That read needs nothing the version reads return, so the
//! two go out together. Each answer names the version it was given at, and
//! only answers given at the pinned versions stand for a read after them.

use std::time::Duration;

use super::*;
use crate::pb::{GetVectorBackendRequest, GetVectorBackendResponse, QueryStage};

const WHAT: &str = "dense execution preflight";

type Answer = (usize, Duration, Result<GetVectorBackendResponse, Status>);

/// One answer or failure per shard the request asked.
pub(in crate::coordinator) struct BackendsAtPin(Vec<Answer>);

impl BackendsAtPin {
    /// Whether every shard of `pinned` that answered did so at the version
    /// and address `pinned` holds for it.
    fn stand_for(&self, asked: &[String], pinned: &CoordinatorServiceImpl) -> bool {
        let Some(claims) = pinned.query_read_versions.as_deref() else {
            return false;
        };
        asked == pinned.node_addrs
            && self.0.iter().all(|(shard, _, answer)| match answer {
                Ok(at) => {
                    pinned.shard_lost(*shard)
                        || StatsClaim::required(at.read_epoch, &at.read_incarnation)
                            .is_ok_and(|claim| claims.get(*shard) == Some(&claim))
                }
                Err(_) => true,
            })
    }
}

impl CoordinatorServiceImpl {
    /// Pin the versions a query reads, and ask every shard for its vector
    /// backend meanwhile when the query's plan needs that.
    pub(in crate::coordinator) async fn pin_for_plan(
        &self,
        dense: bool,
    ) -> Result<(Self, Vec<(String, StatsClaim)>), Status> {
        if !dense || self.has_clustered_vectors() {
            return self.pin_read_versions().await;
        }
        let ((mut pinned, reads), backends) =
            tokio::try_join!(self.pin_read_versions(), self.ask_backends())?;
        for (shard, _, answer) in &backends.0 {
            if let Ok(at) = answer {
                // True of the target whichever version it answered at.
                let addr = &self.node_addrs[*shard];
                self.health.leaves_reported(addr, at.leaf_shards);
            }
        }
        if backends.stand_for(&self.node_addrs, &pinned) {
            pinned.backends_at_pin = Some(Arc::new(backends));
        }
        Ok((pinned, reads))
    }

    async fn ask_backends(&self) -> Result<BackendsAtPin, Status> {
        let deadline = self.fanout_deadline();
        let mut asked = tokio::task::JoinSet::new();
        for (shard, addr) in self.node_addrs.iter().enumerate() {
            if self.shard_lost(shard) {
                continue;
            }
            let mut client = self.node_client(addr)?;
            let call = self.shard_call(shard, deadline);
            asked.spawn(async move {
                let started = std::time::Instant::now();
                let read = client.get_vector_backend(GetVectorBackendRequest {});
                let answer = call.answer(WHAT, read).await;
                (shard, started.elapsed(), answer)
            });
        }
        let mut answers = Vec::with_capacity(asked.len());
        while let Some(answer) = asked.join_next().await {
            answers.push(
                answer.map_err(|error| Status::internal(format!("{WHAT} task failed: {error}")))?,
            );
        }
        answers.sort_unstable_by_key(|&(shard, ..)| shard);
        Ok(BackendsAtPin(answers))
    }

    /// The vector backend of every shard the request still asks, in shard
    /// order: as asked beside the pin, or asked now.
    pub(super) async fn dense_backends(
        &self,
    ) -> Result<Vec<(usize, GetVectorBackendResponse)>, Status> {
        let Some(at_pin) = &self.backends_at_pin else {
            let shards = 0..self.node_addrs.len();
            return self
                .ask_shards(
                    QueryStage::Admission,
                    WHAT,
                    shards,
                    |_, mut client| async move {
                        client.get_vector_backend(GetVectorBackendRequest {}).await
                    },
                )
                .await;
        };
        let mut backends = Vec::with_capacity(at_pin.0.len());
        for (shard, elapsed, answer) in &at_pin.0 {
            if self.shard_lost(*shard) {
                continue;
            }
            match answer {
                Ok(backend) => backends.push((*shard, backend.clone())),
                Err(error) if self.lose_shard(*shard, QueryStage::Admission, error, *elapsed) => {}
                Err(error) => return Err(error.clone()),
            }
        }
        Ok(backends)
    }
}
