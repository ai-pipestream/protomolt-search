//! Request-owned shard capability discovery.
use super::dense_execution::is_configured_ann;
use super::health_ledger::HealthLedger;
use super::shard_asks::FailedCopy;
use super::CoordinatorServiceImpl;
use crate::pb::{GetVectorBackendRequest, GetVectorBackendResponse, QueryIssue, QueryIssueReason};
use crate::query_status::both_failed;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::task::JoinSet;
use tonic::{Code, Status};

/// What one shard's capability probe found.
enum Probed {
    Backend(String, Box<GetVectorBackendResponse>),
    /// The shard refused or failed the probe. Its fan-out call reports why.
    Unknown,
    /// No copy of the shard said anything within the shard timeout, or one is a relay
    /// that waited as long for a node below it.
    Silent(String, Status),
}

/// Dropping the owner aborts outstanding RPCs. Relay request owners also
/// explicitly drain them before publishing a terminal result.
pub(crate) struct ShardVectorRowProbe {
    tasks: JoinSet<Probed>,
    observed: Vec<(String, u64)>,
    silent: Vec<(String, Status)>,
    /// Relays that answered without a node below them.
    short: Vec<(String, Box<GetVectorBackendResponse>)>,
    cache: Arc<Mutex<HashMap<String, u64>>>,
    /// Where each answering shard's leaf shard count is kept, and whether
    /// it walks a graph.
    ledger: Arc<HealthLedger>,
}

impl ShardVectorRowProbe {
    /// Cancellation safe: observations remain owned here if this wait is
    /// interrupted by a map notification that leaves the revision unchanged.
    pub(crate) async fn wait(&mut self) {
        while let Some(result) = self.tasks.join_next().await {
            match result {
                Ok(Probed::Backend(addr, backend)) if !backend.issues.is_empty() => {
                    // Its rows are not those of later requests.
                    self.short.push((addr, backend));
                }
                Ok(Probed::Backend(addr, backend)) => {
                    self.ledger.leaves_reported(&addr, backend.leaf_shards);
                    if let Some(descriptor) = &backend.descriptor {
                        let walks = is_configured_ann(descriptor.quality_contract());
                        self.ledger.walks_reported(&addr, walks);
                        self.observed.push((addr, backend.num_vectors));
                    }
                }
                Ok(Probed::Silent(addr, error)) => self.silent.push((addr, error)),
                Ok(Probed::Unknown) | Err(_) => {}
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
/// ends in time or not; that call may ask other copies than the probe did. Not so
/// when a copy is a relay that gave up a silent node, and the other has no answer
/// either: that call would wait for the node once more.
async fn probe_backend(
    (shard, addr): (usize, String),
    primary: crate::link::NodeLink,
    replica: Option<crate::link::NodeLink>,
    request: GetVectorBackendRequest,
    deadline: tokio::time::Instant,
) -> Probed {
    let ask = |mut link: crate::link::NodeLink| {
        let request = request.clone();
        async move {
            let answer = link.get_vector_backend(request).await;
            answer.map(tonic::Response::into_inner)
        }
    };
    let failed = FailedCopy::default();
    let answer = async {
        let Some(replica) = replica else {
            return ask(primary).await;
        };
        let (first, second) = (ask(primary), ask(replica));
        tokio::pin!(first, second);
        tokio::select! {
            found = &mut first => match found {
                Ok(backend) => Ok(backend),
                // A primary that refused is not waited on through its
                // replica: its fan-out call reports the refusal.
                Err(error) if !crate::query_status::replica_may_answer(&error) => Err(error),
                Err(error) => {
                    failed.primary(&error);
                    second.await.map_err(|other| both_failed(shard as u32, &error, &other))
                }
            },
            found = &mut second => match found {
                Ok(backend) => Ok(backend),
                Err(error) => {
                    failed.replica(&error);
                    first.await.map_err(|other| both_failed(shard as u32, &other, &error))
                }
            },
        }
    };
    let ended = tokio::time::timeout_at(deadline, answer).await;
    let gave_up = |error: &Status| error.code() == Code::DeadlineExceeded;
    let error = match ended {
        Ok(Ok(backend)) => return Probed::Backend(addr, Box::new(backend)),
        Ok(Err(error)) => Some(error).filter(gave_up),
        // One copy has spoken: the shard is not silent, whatever the
        // other does by the deadline.
        Err(_) if failed.error().is_some_and(|error| !gave_up(&error)) => None,
        Err(_) => {
            let late = Status::deadline_exceeded(format!(
                "shard {shard} did not report its vector backend within the shard timeout"
            ));
            Some(failed.timed_out(shard as u32, late))
        }
    };
    error.map_or(Probed::Unknown, |error| Probed::Silent(addr, error))
}

impl CoordinatorServiceImpl {
    pub(crate) fn shard_vector_row_probe(&self) -> ShardVectorRowProbe {
        let mut probe = ShardVectorRowProbe {
            tasks: JoinSet::new(),
            observed: Vec::new(),
            silent: Vec::new(),
            short: Vec::new(),
            cache: Arc::clone(&self.shard_vector_rows),
            ledger: Arc::clone(&self.health),
        };
        if self.has_clustered_vectors() || self.node_addrs.is_empty() {
            return probe;
        }
        // A shard the request already goes on without is not probed again, nor
        // is a relay it goes on without a part of: that part would count for
        // the whole in every later request.
        let uncached: Vec<usize> = {
            let cache = probe.cache.lock().expect("shard vector row cache poisoned");
            (0..self.node_addrs.len())
                .filter(|shard| !self.shard_lost(*shard) && self.known_left_out(*shard).is_empty())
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
            // A relay gives up a silent child in time, or this request would lose
            // the whole relay.
            let request = GetVectorBackendRequest {
                allow_partial_results: self.may_read_partly(shard),
                ..self.backend_request_of(shard)
            };
            probe.tasks.spawn(probe_backend(
                (shard, addr),
                client,
                replica,
                request,
                deadline,
            ));
        }
        probe
    }

    /// Keep the leaf shards that shard `shard`'s backend report says its
    /// target answers for. A report of none is refused, as a node reports
    /// itself and a relay its children.
    pub(crate) fn note_leaf_shards(
        &self,
        shard: usize,
        backend: &crate::pb::GetVectorBackendResponse,
    ) -> Result<(), Status> {
        let addr = &self.node_addrs[shard];
        if backend.leaf_shards == 0 {
            return Err(Status::failed_precondition(format!(
                "shard {shard} ({addr}) reports no leaf shards with its vector backend"
            )));
        }
        self.keep_leaf_shards(shard, backend.leaf_shards, backend.issues.is_empty());
        Ok(())
    }

    /// Keep that shard `shard` answers for `leaves` leaf shards, whichever of its
    /// copies said so: the answer counts them by its primary. A relay
    /// whose answer is not `whole` counts as many below a node it lost as it last
    /// heard of, which may be too few, so that never lowers what is known: a later
    /// answer without the node would else look whole.
    pub(crate) fn keep_leaf_shards(&self, shard: usize, leaves: u32, whole: bool) {
        let read = &self.node_addrs[shard];
        let scope = self.request_scope.as_ref();
        let primary = scope.map_or(read, |scope| scope.primary(shard));
        let other = (primary != read).then_some(primary);
        for addr in std::iter::once(read).chain(other) {
            let known = match whole {
                true => 0,
                false => self.health.leaves(std::slice::from_ref(addr))[0],
            };
            self.health.leaves_reported(addr, leaves.max(known));
        }
    }

    /// The request for shard `shard`'s vector backend: a relay reports it
    /// without the nodes this request already goes on without.
    pub(crate) fn backend_request_of(&self, shard: usize) -> crate::pb::GetVectorBackendRequest {
        crate::pb::GetVectorBackendRequest {
            left_out: self.known_left_out(shard),
            allow_partial_results: false,
            caller_timeout_ms: Some(self.fanout_timeout_ms()),
        }
    }

    /// Keep the vector rows `shard` reported for later requests, unless this
    /// one goes on without a part of them.
    pub(crate) fn note_vector_rows(&self, shard: usize, rows: u64) {
        if self.known_left_out(shard).is_empty() {
            self.shard_vector_rows
                .lock()
                .expect("shard vector row cache poisoned")
                .insert(self.node_addrs[shard].clone(), rows);
        }
    }

    /// The leaf shards behind every target here, by what each reported last.
    pub(crate) fn leaf_shards_below(&self) -> u32 {
        let leaves = self.health.leaves(&self.node_addrs);
        leaves.into_iter().fold(0, u32::saturating_add)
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
    /// fails otherwise. So it does without the nodes that were silent to a relay.
    /// One that refused the relay is left to its fan-out call, as a shard is.
    pub(crate) fn settle_silent_shards(
        &self,
        probe: &ShardVectorRowProbe,
        waited: std::time::Duration,
    ) -> Result<(), Status> {
        let mut failed = None;
        for (addr, error) in &probe.silent {
            let Some(shard) = self.node_addrs.iter().position(|node| node == addr) else {
                continue;
            };
            // Each is noted, or a complete answer would wait once for every one of them.
            if !self.lose_shard(shard, crate::pb::QueryStage::Dense, error, waited) {
                failed.get_or_insert(error);
            }
        }
        if let Some(error) = failed {
            return Err(error.clone());
        }
        for (addr, backend) in &probe.short {
            let Some(shard) = self.node_addrs.iter().position(|node| node == addr) else {
                continue;
            };
            let silent = |issue: &QueryIssue| issue.reason == QueryIssueReason::ShardTimeout as i32;
            if backend.issues.iter().any(silent) {
                self.first_read_told(shard, backend.coverage, backend.issues.clone())?;
            } else {
                self.keep_leaf_shards(shard, backend.leaf_shards, false);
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
            short: Vec::new(),
            cache: Arc::clone(&coordinator.shard_vector_rows),
            ledger: Arc::clone(&coordinator.health),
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
            short: Vec::new(),
            cache: Arc::clone(&coordinator.shard_vector_rows),
            ledger: Arc::clone(&coordinator.health),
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

    #[tokio::test]
    async fn a_probe_keeps_the_leaf_shards_of_every_backend_it_reads() {
        let addrs = vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".into(),
        ];
        let coordinator = CoordinatorServiceImpl::new(addrs.clone());
        let mut probe = coordinator.shard_vector_row_probe();
        probe.tasks.abort_all();
        for (addr, descriptor, leaf_shards) in [(&addrs[0], true, 3), (&addrs[1], false, 2)] {
            let backend = crate::pb::GetVectorBackendResponse {
                descriptor: descriptor.then(Default::default),
                num_vectors: 42,
                leaf_shards,
                ..Default::default()
            };
            let addr = addr.clone();
            probe
                .tasks
                .spawn(async move { Probed::Backend(addr, Box::new(backend)) });
        }
        probe.wait().await;
        assert_eq!(coordinator.health.leaves(&addrs), [3, 2]);
        let rows = coordinator.shard_vector_rows.lock().unwrap().clone();
        assert_eq!(
            rows,
            HashMap::from([(addrs[0].clone(), 42)]),
            "rows of a configured one"
        );
    }

    #[test]
    fn a_backend_report_of_no_leaf_shards_is_refused() {
        let addr = "http://127.0.0.1:1".to_string();
        let coordinator = CoordinatorServiceImpl::new(vec![addr.clone()]);
        let mut backend = crate::pb::GetVectorBackendResponse::default();
        let error = coordinator.note_leaf_shards(0, &backend).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(
            error.message().contains("reports no leaf shards"),
            "{error}"
        );
        backend.leaf_shards = 2;
        coordinator.note_leaf_shards(0, &backend).unwrap();
        assert_eq!(coordinator.health.leaves(&[addr]), [2]);
    }
}
