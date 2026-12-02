//! Request-owned shard capability discovery.
use super::CoordinatorServiceImpl;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::task::JoinSet;
use tonic::Status;

/// What one shard's capability probe found.
enum Probed {
    Backend(String, Box<crate::pb::GetVectorBackendResponse>),
    /// The shard refused or failed the probe. Its fan-out call reports why.
    Unknown,
    /// No copy of the shard said anything within the shard timeout.
    Silent(String),
}

/// Dropping the owner aborts outstanding RPCs. Relay request owners also
/// explicitly drain them before publishing a terminal result.
pub(crate) struct ShardVectorRowProbe {
    tasks: JoinSet<Probed>,
    observed: Vec<(String, u64)>,
    silent: Vec<String>,
    cache: Arc<Mutex<HashMap<String, u64>>>,
}

impl ShardVectorRowProbe {
    /// Cancellation safe: observations remain owned here if this wait is
    /// interrupted by a map notification that leaves the revision unchanged.
    pub(crate) async fn wait(&mut self) {
        while let Some(result) = self.tasks.join_next().await {
            match result {
                Ok(Probed::Backend(addr, backend)) if backend.descriptor.is_some() => {
                    self.observed.push((addr, backend.num_vectors));
                }
                Ok(Probed::Silent(addr)) => self.silent.push(addr),
                Ok(Probed::Backend(..) | Probed::Unknown) | Err(_) => {}
            }
        }
        if !self.observed.is_empty() {
            let mut cache = self.cache.lock().expect("shard vector row cache poisoned");
            for (addr, rows) in self.observed.drain(..) {
                cache.insert(addr, rows);
            }
        }
    }

    pub(crate) async fn shutdown(&mut self) {
        // JoinSet::shutdown discards successful outputs too. Abort unfinished
        // RPCs, then collect ready results and publish all observations through
        // the same path as a completed wait before releasing the request.
        self.tasks.abort_all();
        self.wait().await;
    }
}

/// Ask a shard, and its replica beside it, for the vector backend. The
/// only clock is the fan-out's own deadline: how long a shard takes to
/// answer never changes what the fan-out is told about it. A shard is
/// silent only when neither copy said anything by then. Once one copy has
/// failed, the shard is left to its fan-out call, whether the other copy
/// ends in time or not; that call may ask other copies than the probe did.
async fn probe_backend(
    addr: String,
    primary: crate::link::NodeLink,
    replica: Option<crate::link::NodeLink>,
    deadline: tokio::time::Instant,
) -> Probed {
    let ask = |mut link: crate::link::NodeLink| async move {
        link.get_vector_backend(crate::pb::GetVectorBackendRequest {})
            .await
            .map(tonic::Response::into_inner)
    };
    let heard = AtomicBool::new(false);
    let answer = async {
        let Some(replica) = replica else {
            return ask(primary).await.ok();
        };
        let (first, second) = (ask(primary), ask(replica));
        tokio::pin!(first, second);
        let other = tokio::select! {
            found = &mut first => match found {
                Ok(backend) => return Some(backend),
                // A primary that refused is not waited on through its
                // replica: its fan-out call reports the refusal.
                Err(error) if !crate::query_status::replica_may_answer(&error) => return None,
                Err(_) => second.as_mut(),
            },
            found = &mut second => match found {
                Ok(backend) => return Some(backend),
                Err(_) => first.as_mut(),
            },
        };
        // One copy has spoken: the shard is not silent, whatever the
        // other does by the deadline.
        heard.store(true, Ordering::Relaxed);
        other.await.ok()
    };
    match tokio::time::timeout_at(deadline, answer).await {
        Ok(Some(backend)) => Probed::Backend(addr, Box::new(backend)),
        Ok(None) => Probed::Unknown,
        Err(_) if heard.load(Ordering::Relaxed) => Probed::Unknown,
        Err(_) => Probed::Silent(addr),
    }
}

impl CoordinatorServiceImpl {
    pub(crate) fn shard_vector_row_probe(&self) -> ShardVectorRowProbe {
        let mut probe = ShardVectorRowProbe {
            tasks: JoinSet::new(),
            observed: Vec::new(),
            silent: Vec::new(),
            cache: Arc::clone(&self.shard_vector_rows),
        };
        if self.has_clustered_vectors() || self.node_addrs.is_empty() {
            return probe;
        }
        // A shard the request already goes on without is not probed again.
        let uncached: Vec<usize> = {
            let cache = probe.cache.lock().expect("shard vector row cache poisoned");
            (0..self.node_addrs.len())
                .filter(|shard| !self.shard_lost(*shard))
                .filter(|shard| cache.get(&self.node_addrs[*shard]).copied().unwrap_or(0) == 0)
                .collect()
        };
        let deadline = self.fanout_deadline();
        for shard in uncached {
            let addr = self.node_addrs[shard].clone();
            let Ok(client) = self.node_client(&addr) else {
                continue;
            };
            let replica = self
                .replica_addrs
                .get(shard)
                .and_then(Option::as_deref)
                .and_then(|replica| self.node_client(replica).ok());
            probe
                .tasks
                .spawn(probe_backend(addr, client, replica, deadline));
        }
        probe
    }

    /// Refresh the per-shard row counts the floor shares are computed from.
    /// A shard that refuses or fails the probe is left to its fan-out call,
    /// which reports the failure as its own.
    pub(crate) async fn ensure_shard_vector_rows(&self) -> Result<(), Status> {
        let started = std::time::Instant::now();
        let mut probe = self.shard_vector_row_probe();
        probe.wait().await;
        self.settle_silent_shards(&probe, started.elapsed())
    }

    /// A shard that stayed silent for the whole shard timeout of its probe
    /// has timed out: the request goes on without it when it may, and
    /// fails otherwise.
    pub(crate) fn settle_silent_shards(
        &self,
        probe: &ShardVectorRowProbe,
        waited: std::time::Duration,
    ) -> Result<(), Status> {
        for addr in &probe.silent {
            let Some(shard) = self.node_addrs.iter().position(|node| node == addr) else {
                continue;
            };
            let error = Status::deadline_exceeded(format!(
                "shard {shard} did not report its vector backend within the shard timeout"
            ));
            if !self.lose_shard(shard, crate::pb::QueryStage::Dense, &error, waited) {
                return Err(error);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn successful_observations_survive_wait_interruption_and_populate_cache() {
        let coordinator = CoordinatorServiceImpl::new(vec!["http://127.0.0.1:1".into()]);
        let mut probe = ShardVectorRowProbe {
            tasks: JoinSet::new(),
            observed: Vec::new(),
            silent: Vec::new(),
            cache: Arc::clone(&coordinator.shard_vector_rows),
        };
        probe.tasks.spawn(async {
            Probed::Backend(
                "http://127.0.0.1:1".into(),
                Box::new(crate::pb::GetVectorBackendResponse {
                    descriptor: Some(Default::default()),
                    num_vectors: 42,
                    ..Default::default()
                }),
            )
        });
        probe.tasks.spawn(std::future::pending());
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while probe.observed.is_empty() {
                // Poll discovery until its successful observation is consumed,
                // then interrupt the still-pending wait at a yield boundary.
                tokio::select! {
                    biased;
                    _ = probe.wait() => panic!("the second probe must remain pending"),
                    _ = tokio::task::yield_now() => {}
                }
            }
        })
        .await
        .expect("successful probe must become observable");
        assert_eq!(probe.observed.len(), 1);
        probe.shutdown().await;
        assert!(
            probe.tasks.is_empty(),
            "shutdown must drain every owned task"
        );
        assert_eq!(
            coordinator.shard_vector_rows.lock().unwrap()["http://127.0.0.1:1"],
            42
        );
        let cached = coordinator.shard_vector_row_probe();
        assert!(
            cached.tasks.is_empty(),
            "positive cached rows must skip new RPCs"
        );
    }

    #[tokio::test]
    async fn shutdown_caches_completed_results_that_wait_has_not_consumed() {
        let coordinator = CoordinatorServiceImpl::new(vec!["http://127.0.0.1:1".into()]);
        let mut probe = ShardVectorRowProbe {
            tasks: JoinSet::new(),
            observed: Vec::new(),
            silent: Vec::new(),
            cache: Arc::clone(&coordinator.shard_vector_rows),
        };
        let completed = probe.tasks.spawn(async {
            Probed::Backend(
                "http://127.0.0.1:1".into(),
                Box::new(crate::pb::GetVectorBackendResponse {
                    descriptor: Some(Default::default()),
                    num_vectors: 42,
                    ..Default::default()
                }),
            )
        });
        probe.tasks.spawn(std::future::pending());
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !completed.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("successful RPC must complete before shutdown");
        assert!(
            probe.observed.is_empty(),
            "wait has not consumed the queued result"
        );
        probe.shutdown().await;
        assert!(
            probe.tasks.is_empty(),
            "pending RPC must be aborted and drained"
        );
        assert_eq!(
            coordinator.shard_vector_rows.lock().unwrap()["http://127.0.0.1:1"],
            42
        );
        assert!(coordinator.shard_vector_row_probe().tasks.is_empty());
    }
}
