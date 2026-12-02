//! Fresh physical read versions and their admission around one query.

use super::*;
use crate::pb::QueryStage;
use crate::query_status::{both_failed, replica_may_answer};

type VersionRead = (String, crate::pb::TermStatsResponse);

async fn read_version(
    (address, mut client): (String, crate::link::NodeLink),
    visibility: Option<crate::pb::DocumentVisibility>,
) -> Result<VersionRead, Status> {
    let response = client
        .term_stats(TermStatsRequest {
            version_only: true,
            terms: Vec::new(),
            fields: Vec::new(),
            visibility,
        })
        .await?
        .into_inner();
    Ok((address, response))
}

/// A version read and, when the replica gave it because the primary
/// failed, the primary's error.
type HedgedRead = (VersionRead, Option<Status>);

/// The replica's read for a primary that failed with `error`. A primary
/// that refused the request fails the query whatever the replica would
/// say.
async fn replica_read(
    shard: usize,
    replica: impl std::future::Future<Output = Result<VersionRead, Status>>,
    error: Status,
) -> Result<HedgedRead, Status> {
    if !replica_may_answer(&error) {
        return Err(error);
    }
    match replica.await {
        Ok(read) => Ok((read, Some(error))),
        Err(replica_error) => Err(both_failed(shard as u32, &error, &replica_error)),
    }
}

/// Read from the primary, falling back to (or hedging with) the replica.
async fn read_version_hedged(
    shard: usize,
    primary: (String, crate::link::NodeLink),
    replica: Option<(String, crate::link::NodeLink)>,
    visibility: Option<crate::pb::DocumentVisibility>,
    hedge_delay: Option<Duration>,
) -> Result<HedgedRead, Status> {
    let mut primary = Box::pin(read_version(primary, visibility.clone()));
    let Some(replica) = replica else {
        return Ok((primary.await?, None));
    };
    let Some(delay) = hedge_delay else {
        return match primary.await {
            Ok(read) => Ok((read, None)),
            Err(error) => replica_read(shard, read_version(replica, visibility), error).await,
        };
    };
    match tokio::time::timeout(delay, &mut primary).await {
        Ok(Ok(read)) => return Ok((read, None)),
        Ok(Err(error)) => {
            return replica_read(shard, read_version(replica, visibility), error).await
        }
        Err(_) => {}
    }
    let mut replica = Box::pin(read_version(replica, visibility));
    tokio::select! {
        result = &mut primary => match result {
            Ok(read) => Ok((read, None)),
            Err(error) => replica_read(shard, replica, error).await,
        },
        result = &mut replica => match result {
            Ok(read) => Ok((read, None)),
            Err(replica_error) => match primary.await {
                Ok(read) => Ok((read, None)),
                Err(error) => Err(both_failed(shard as u32, &error, &replica_error)),
            },
        },
    }
}

type VersionTask = (usize, Duration, Result<HedgedRead, Status>);

impl CoordinatorServiceImpl {
    /// One version read per shard the request has not gone on without.
    fn spawn_version_reads(
        &self,
        allow_replicas: bool,
    ) -> Result<tokio::task::JoinSet<VersionTask>, Status> {
        let mut tasks = tokio::task::JoinSet::new();
        let deadline = self.fanout_deadline();
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if self.shard_lost(shard) {
                continue;
            }
            let primary = (node.clone(), self.node_client(node)?);
            let replica = if allow_replicas {
                self.replica_addrs
                    .get(shard)
                    .and_then(Option::as_ref)
                    .map(|addr| self.node_client(addr).map(|link| (addr.clone(), link)))
                    .transpose()?
            } else {
                None
            };
            let visibility = self.document_visibility.clone();
            let hedge_delay = self.knobs.hedge_delay();
            tasks.spawn(async move {
                let started = std::time::Instant::now();
                let attempt = read_version_hedged(shard, primary, replica, visibility, hedge_delay);
                let result = tokio::time::timeout_at(deadline, attempt)
                    .await
                    .unwrap_or_else(|_| {
                        Err(Status::deadline_exceeded(
                            "query version probe exceeded the shard timeout",
                        ))
                    });
                (shard, started.elapsed(), result)
            });
        }
        Ok(tasks)
    }

    /// Read fresh versions without using the statistics cache. A version-only
    /// TermStats request is supported by nodes and relays, including shards
    /// without lexical rows. Its version covers the shard's physical rows.
    ///
    /// `pinning` reads the versions a query is about to hold: a replica may
    /// stand in for its primary, and a request that accepts a partial
    /// answer goes on without a shard that cannot be read. A shard the
    /// request goes on without is not read and holds no version.
    pub(in crate::coordinator) async fn read_query_versions(
        &self,
        pinning: bool,
    ) -> Result<Vec<(String, StatsClaim)>, Status> {
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut known = vec![false; scope.column_count()];
        let mut tasks = self.spawn_version_reads(pinning)?;
        let mut versions: Vec<(String, StatsClaim)> = self
            .node_addrs
            .iter()
            .map(|node| (node.clone(), StatsClaim::default()))
            .collect();
        while let Some(task) = tasks.join_next().await {
            let (shard, elapsed, read) = task
                .map_err(|error| Status::internal(format!("query version task failed: {error}")))?;
            let ((address, response), primary_error) = match read {
                Ok(read) => read,
                Err(error)
                    if pinning
                        && self.lose_shard(shard, QueryStage::Admission, &error, elapsed) =>
                {
                    continue;
                }
                Err(error) => {
                    self.shard_failed(shard, &error);
                    return Err(error);
                }
            };
            if let Some(error) = &primary_error {
                self.shard_failed_over(shard, QueryStage::Admission, error);
            }
            scope.validate_response(&response)?;
            crate::visibility::validate_stats_mode(true, &response)?;
            for (known, present) in known.iter_mut().zip(response.visibility_columns_known) {
                *known |= present;
            }
            versions[shard] = (
                address,
                StatsClaim::required(response.stats_epoch, &response.stats_incarnation)?,
            );
        }
        self.check_visibility_columns(&known)?;
        Ok(versions)
    }

    pub(crate) fn admitted_read_claims(&self) -> Result<Vec<StatsClaim>, Status> {
        self.query_read_versions
            .as_ref()
            .map(|claims| claims.as_ref().clone())
            .ok_or_else(|| Status::failed_precondition("query has no admitted physical read set"))
    }

    pub(in crate::coordinator) async fn pin_read_versions(
        &self,
    ) -> Result<(Self, Vec<(String, StatsClaim)>), Status> {
        let reads = self.read_query_versions(true).await?;
        let mut pinned = self.clone();
        pinned.node_addrs = reads.iter().map(|(address, _)| address.clone()).collect();
        pinned.replica_addrs.clear();
        pinned.query_read_versions =
            Some(Arc::new(reads.iter().map(|(_, claim)| *claim).collect()));
        Ok((pinned, reads))
    }

    /// Read every shard again and refuse an answer whose data moved under
    /// it. A shard the request went on without holds nothing to compare; a
    /// shard that answered the query and cannot be read now fails it, since
    /// its rows can no longer be certified.
    pub(in crate::coordinator) async fn validate_read_versions(
        &self,
        reads: &[(String, StatsClaim)],
    ) -> Result<(), Status> {
        let now = self.read_query_versions(false).await?;
        let unchanged = now.len() == reads.len()
            && now
                .iter()
                .zip(reads)
                .enumerate()
                .all(|(shard, (now, pinned))| self.shard_lost(shard) || now == pinned);
        if !unchanged {
            return Err(Status::failed_precondition(
                "query data changed during execution; restart from the first page",
            ));
        }
        Ok(())
    }
}
