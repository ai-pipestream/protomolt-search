//! Fresh physical read versions and their admission around one query.

use super::*;
use crate::coordinator::shard_asks::{by_deadline, FailedCopy};
use crate::pb::QueryStage;
use crate::query_status::{both_failed, may_degrade, replica_may_answer, shard_reason};
use crate::stats_identity::stale_stats_epoch_status;

type VersionRead = (String, crate::pb::TermStatsResponse);

async fn read_version(
    (address, mut client): (String, crate::link::NodeLink),
    request: TermStatsRequest,
) -> Result<VersionRead, Status> {
    let response = client.term_stats(request).await?.into_inner();
    Ok((address, response))
}

/// A version read and, when the replica gave it because the primary
/// failed, the primary's error.
type HedgedRead = (VersionRead, Option<Status>);

fn version_read_timed_out() -> Status {
    Status::deadline_exceeded("query version probe exceeded the shard timeout")
}

/// The replica's read for a primary that failed with `error`. A primary
/// that refused the request fails the query whatever the replica would
/// say. The error is noted for the shard's clock while the replica is
/// awaited.
async fn replica_read(
    (shard, failed): (usize, &FailedCopy),
    replica: impl std::future::Future<Output = Result<VersionRead, Status>>,
    error: Status,
) -> Result<HedgedRead, Status> {
    if !replica_may_answer(&error) {
        return Err(error);
    }
    failed.primary(&error);
    match replica.await {
        Ok(read) => Ok((read, Some(error))),
        Err(replica_error) => Err(both_failed(shard as u32, &error, &replica_error)),
    }
}

/// Read from the primary, falling back to (or hedging with) the replica.
/// What one copy fails with while the other is awaited is noted in
/// `failed`, for the clock the caller holds the pair to.
async fn read_version_hedged(
    (shard, failed): (usize, &FailedCopy),
    primary: (String, crate::link::NodeLink),
    replica: Option<(String, crate::link::NodeLink)>,
    request: TermStatsRequest,
    hedge_delay: Option<Duration>,
) -> Result<HedgedRead, Status> {
    let pair = (shard, failed);
    let mut primary = Box::pin(read_version(primary, request.clone()));
    let Some(replica) = replica else {
        return Ok((primary.await?, None));
    };
    let asked_last = |replica, mut request: TermStatsRequest| {
        request.caller_timeout_ms = failed.time_left_ms(request.caller_timeout_ms);
        read_version(replica, request)
    };
    let Some(delay) = hedge_delay else {
        return match primary.await {
            Ok(read) => Ok((read, None)),
            Err(error) => replica_read(pair, asked_last(replica, request), error).await,
        };
    };
    match tokio::time::timeout(delay, &mut primary).await {
        Ok(Ok(read)) => return Ok((read, None)),
        Ok(Err(error)) => return replica_read(pair, asked_last(replica, request), error).await,
        Err(_) => {}
    }
    failed.both_awaited();
    let mut replica = Box::pin(asked_last(replica, request));
    tokio::select! {
        result = &mut primary => match result {
            Ok(read) => Ok((read, None)),
            Err(error) => replica_read(pair, replica, error).await,
        },
        result = &mut replica => match result {
            Ok(read) => Ok((read, None)),
            Err(replica_error) => {
                failed.replica(&replica_error);
                match primary.await {
                    Ok(read) => Ok((read, None)),
                    Err(error) => Err(both_failed(shard as u32, &error, &replica_error)),
                }
            }
        },
    }
}

/// What the shards told of the versions they are at.
struct VersionsRead {
    /// The copy that answered for each shard, and its version.
    versions: Vec<(String, StatsClaim)>,
    /// The shards taken at a remembered version, because they said nothing.
    unheard: Vec<bool>,
    /// What each shard found for the prefixes asked with its version.
    prefixes: Vec<Option<Vec<crate::pb::TermPrefixMatches>>>,
}

type VersionTask = (usize, Duration, Result<HedgedRead, Status>);

impl CoordinatorServiceImpl {
    /// One version read per shard the request has not gone on without.
    fn spawn_version_reads(
        &self,
        pinning: bool,
        remembered: &[Option<StatsClaim>],
    ) -> Result<tokio::task::JoinSet<VersionTask>, Status> {
        let mut tasks = tokio::task::JoinSet::new();
        let deadline = self.fanout_deadline();
        let lookups = self.lookups_for(pinning);
        for (shard, node) in self.node_addrs.iter().enumerate() {
            if self.shard_lost(shard) || self.leaves_alone(shard) {
                continue;
            }
            let primary = (node.clone(), self.node_client(node)?);
            let replica = if pinning {
                self.replica_addrs
                    .get(shard)
                    .and_then(Option::as_ref)
                    .map(|addr| self.node_client(addr).map(|link| (addr.clone(), link)))
                    .transpose()?
            } else {
                None
            };
            let request = TermStatsRequest {
                version_only: true,
                visibility: self.document_visibility.clone(),
                prefixes: lookups.to_vec(),
                ..Default::default()
            };
            let mut request = self.stats_request_of(shard, request);
            let claim = remembered.get(shard).copied().flatten();
            // One that the search has a version of is not needed, and a part of
            // it would only make the answer look short.
            request.allow_partial_results =
                pinning && claim.is_none() && self.may_read_partly(shard);
            let hedge_delay = self.knobs.hedge_delay();
            let started = std::time::Instant::now();
            let read = async move {
                // The shard's two copies have this one clock.
                let failed = FailedCopy::until(Some(deadline));
                let pair = (shard, &failed);
                let attempt = read_version_hedged(pair, primary, replica, request, hedge_delay);
                let late = || failed.timed_out(shard as u32, version_read_timed_out());
                by_deadline(deadline, attempt, late).await
            };
            let Some(claim) = claim else {
                tasks.spawn(async move {
                    let read = read.await;
                    (shard, started.elapsed(), read)
                });
                continue;
            };
            let (heard, node_addr) = (self.late_version(shard, claim), node.clone());
            let heard = move |read: Result<HedgedRead, Status>| match read {
                // A copy numbers its versions on its own.
                Ok(((address, _), _)) if address != node_addr => {}
                read => heard(read.map(|((_, stats), _)| stats)),
            };
            let read = self.version_in_time(node, None, read, heard);
            tasks.spawn(async move {
                let read = read.await.unwrap_or_else(|| Err(version_read_timed_out()));
                (shard, started.elapsed(), read)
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
    /// request goes on without is not read and holds no version. One that cannot
    /// be reached, or says nothing within the version check timeout, is at the
    /// version `remembered` holds for it, if any, and is told apart in the
    /// `unheard`.
    async fn read_versions_or(
        &self,
        pinning: bool,
        remembered: &[Option<StatsClaim>],
    ) -> Result<VersionsRead, Status> {
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut known = vec![false; scope.column_count()];
        let mut tasks = self.spawn_version_reads(pinning, remembered)?;
        let held = |shard: usize| remembered.get(shard).copied().flatten();
        let mut versions: Vec<(String, StatsClaim)> = self
            .node_addrs
            .iter()
            .map(|node| (node.clone(), StatsClaim::default()))
            .collect();
        let mut unheard: Vec<bool> = (0..versions.len())
            .map(|shard| self.leaves_alone(shard))
            .collect();
        for shard in (0..versions.len()).filter(|shard| unheard[*shard]) {
            versions[shard].1 = held(shard).unwrap_or_default();
        }
        let mut prefixes = vec![None; versions.len()];
        while let Some(task) = tasks.join_next().await {
            let (shard, elapsed, read) = task
                .map_err(|error| Status::internal(format!("query version task failed: {error}")))?;
            let ((address, mut response), primary_error) = match read {
                Ok(read) => read,
                Err(error) if may_degrade(shard_reason(&error)) && held(shard).is_some() => {
                    versions[shard].1 = held(shard).unwrap_or_default();
                    unheard[shard] = true;
                    continue;
                }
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
            match &primary_error {
                Some(error) => self.shard_failed_over(shard, QueryStage::Admission, error),
                None if address != self.node_addrs[shard] => {
                    self.shard_by_replica(shard, QueryStage::Admission);
                }
                None => {}
            }
            scope.validate_response(&response)?;
            crate::visibility::validate_stats_mode(true, &response)?;
            crate::visibility::validate_prefix_matches(self.lookups_for(pinning).len(), &response)?;
            prefixes[shard] = Some(std::mem::take(&mut response.prefix_matches));
            for (known, present) in known.iter_mut().zip(&response.visibility_columns_known) {
                *known |= present;
            }
            let version = StatsClaim::just_read(&response)?;
            self.first_read_told(shard, response.coverage, response.issues)?;
            // A copy numbers its versions on its own.
            if address == self.node_addrs[shard] && self.known_left_out(shard).is_empty() {
                self.stats_cache.note_version(shard, version);
            }
            versions[shard] = (address, version);
        }
        self.check_visibility_columns(&known)?;
        Ok(VersionsRead {
            versions,
            unheard,
            prefixes,
        })
    }

    pub(crate) fn admitted_read_claims(&self) -> Result<Vec<StatsClaim>, Status> {
        self.query_read_versions
            .as_ref()
            .map(|claims| claims.as_ref().clone())
            .ok_or_else(|| Status::failed_precondition("query has no admitted physical read set"))
    }

    /// The rows shard `shard` held when this request pinned its versions, for
    /// a call to read; none for a request that pinned none, and for a relay.
    pub(in crate::coordinator) fn pinned_rows(&self, shard: usize) -> Option<crate::pb::RowsAsOf> {
        self.query_read_versions.as_ref()?.get(shard)?.as_of()
    }

    /// As [`Self::pinned_rows`], with the claim they came with.
    pub(in crate::coordinator) fn pinned_version(
        &self,
        shard: usize,
    ) -> Option<(StatsClaim, crate::pb::RowsAsOf)> {
        let claim = *self.query_read_versions.as_ref()?.get(shard)?;
        Some((claim, claim.as_of()?))
    }

    /// This request at versions pinned now, for a route whose every call can
    /// read the rows of one, and what [`Self::validate_read_versions`] is to
    /// check when a shard named none.
    ///
    /// The request takes no row from a shard that `mask` rules out, only its
    /// counts. One that cannot be reached is pinned at the version of the
    /// statistics remembered of it, so it is needed only without those.
    pub(in crate::coordinator) async fn pin_whole_read(
        &self,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<(Self, Vec<(String, StatsClaim)>), Status> {
        let remembered = self.remembered_versions(mask);
        let read = self.read_versions_or(true, &remembered).await?;
        let (mut pinned, reads) = self.pinned_at(read);
        pinned.reads_at_pin = pinned.names_pinned_rows();
        Ok((pinned, reads))
    }

    /// Refuse what this request read when a shard is no longer at its version
    /// in `reads`. One that `mask` rules out and that cannot be reached is
    /// passed over, as [`Self::pin_whole_read`] does. Nothing is asked when
    /// every call named its rows.
    pub(in crate::coordinator) async fn check_whole_read(
        &self,
        mask: Option<&crate::placement::ShardMask>,
        reads: &[(String, StatsClaim)],
    ) -> Result<(), Status> {
        if self.reads_at_pin {
            return Ok(());
        }
        let held = |(shard, (_, claim)): (usize, &(String, StatsClaim))| {
            let skipped = mask.is_some_and(|mask| mask.skipped[shard]);
            skipped.then_some(*claim)
        };
        let held: Vec<_> = reads.iter().enumerate().map(held).collect();
        let now = self.read_versions_or(false, &held).await?.versions;
        let moved = |(shard, (now, read)): (usize, (&(String, StatsClaim), _))| {
            !self.shard_lost(shard) && now != read
        };
        if now.iter().zip(reads).enumerate().any(moved) {
            return Err(stale_stats_epoch_status(
                "data changed under the search; search again",
            ));
        }
        Ok(())
    }

    /// The reader for a query whose every row passes `filter`, so that it
    /// takes none from a shard that the filter rules out. A shard's counts may
    /// then come from what is remembered of them, see [`Self::pin_whole_read`],
    /// and the other reads of it end when a version check would.
    pub(in crate::coordinator) fn ruling_out_by(
        &self,
        filter: Option<&crate::pb::FilterExpr>,
    ) -> Self {
        let whole_view = self.document_visibility.is_none() && !self.scoped_vector_scan();
        self.ruling_out(
            filter
                .filter(|_| whole_view)
                .and_then(|it| self.shard_mask(Some(it))),
        )
    }

    /// Whether the filter of this request rules out `shard`.
    pub(in crate::coordinator) fn rules_out(&self, shard: usize) -> bool {
        let ruled_out = self.ruled_out.as_ref();
        ruled_out.is_some_and(|mask| mask.skipped[shard])
    }

    /// Whether this request goes on without what `shard` was to say, because
    /// its filter rules the shard out and `error` is that the shard is away.
    pub(in crate::coordinator) fn does_without(&self, shard: usize, error: &Status) -> bool {
        self.rules_out(shard) && may_degrade(shard_reason(error))
    }

    /// What `shard` answered, or none when this request goes on without it. Its
    /// error is then left in `away`: what no other shard knows, this one might.
    pub(in crate::coordinator) fn wanted_answer<T>(
        &self,
        shard: usize,
        answer: Result<T, Status>,
        away: &mut Option<Status>,
    ) -> Result<Option<T>, Status> {
        match answer {
            Err(error) if self.does_without(shard, &error) => {
                *away = Some(error);
                Ok(None)
            }
            answer => answer.map(Some),
        }
    }

    /// `deadline`, or for a shard that is ruled out the end of a version check
    /// when that comes first.
    pub(in crate::coordinator) fn deadline_of(
        &self,
        shard: usize,
        deadline: tokio::time::Instant,
    ) -> tokio::time::Instant {
        let check = tokio::time::Instant::now() + self.limits.version_check_timeout;
        match self.rules_out(shard) {
            true => deadline.min(check),
            false => deadline,
        }
    }

    pub(in crate::coordinator) async fn pin_read_versions(
        &self,
    ) -> Result<(Self, Vec<(String, StatsClaim)>), Status> {
        let ruled_out = self.ruled_out.clone();
        let remembered = self.remembered_versions(ruled_out.as_deref());
        let read = self.read_versions_or(true, &remembered).await?;
        Ok(self.pinned_at(read))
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

    fn pinned_at(&self, read: VersionsRead) -> (Self, Vec<(String, StatsClaim)>) {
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

    /// This request with every shard read at the rows its claim in `claims`
    /// counted, and those claims. A claim equal to the pinned one is of the
    /// same rows, so it names them too.
    ///
    /// Rows that cached statistics counted may be long out of date. They are
    /// named only when `checked`: the caller then drops every answer unless
    /// each shard also takes the claim itself, which tells that it stood there
    /// during the request.
    ///
    /// Unless every shard's rows are known, no call names any: two calls of one
    /// shard then read one state only if nothing is written between them, which
    /// their answers tell.
    pub(in crate::coordinator) fn reading_at(
        &self,
        mut claims: Vec<StatsClaim>,
        checked: bool,
    ) -> (Self, Vec<StatsClaim>) {
        if let Some(pinned) = &self.query_read_versions {
            for (claim, pinned) in claims.iter_mut().zip(pinned.iter()) {
                if claim == pinned {
                    *claim = *pinned;
                }
            }
        }
        let read = claims.iter().map(|claim| match checked {
            true => claim.naming(),
            false => *claim,
        });
        let mut reader = self.clone();
        reader.query_read_versions = Some(Arc::new(read.collect()));
        if reader.names_pinned_rows() {
            // Each copy numbers its rows on its own.
            reader.replica_addrs.clear();
            reader.reads_at_pin = true;
            return (reader, claims);
        }
        let claims = claims.into_iter().map(StatsClaim::enforced).collect();
        (self.clone(), claims)
    }

    /// This request with a vector scan that each shard refuses unless it still
    /// stands at its claim in `claims`, for claims that may be out of date.
    /// Every shard that scanned then stood there during the request, so
    /// [`Self::reading_at`] may name the counted rows to the calls after it. A
    /// shard ruled out of the scan is left to [`Self::check_unasked_shards`].
    /// `None` when that would tell nothing: a relay's version is not one of
    /// its rows, and a clustered provider scans instead of the shards.
    pub(in crate::coordinator) fn scanning_under(&self, claims: &[StatsClaim]) -> Option<Self> {
        let counted = claims.iter().all(|claim| claim.naming().as_of().is_some());
        if self.has_clustered_vectors() || !counted {
            return None;
        }
        let mut reader = self.clone();
        // A replica is another copy, at a version of its own.
        reader.replica_addrs.clear();
        reader.query_read_versions = Some(Arc::new(claims.to_vec()));
        reader.scans_under_claims = true;
        Some(reader)
    }

    /// Refuse a scoring round whose statistics are out of date for a shard
    /// that `mask` leaves out of it. The shards it asks take their claims with
    /// the scoring call; the share of one it does not ask is in every score
    /// too. Runs beside the round.
    pub(in crate::coordinator) async fn check_unasked_shards(
        &self,
        mask: Option<&crate::placement::ShardMask>,
        claims: &[StatsClaim],
    ) -> Result<(), Status> {
        let skipped = |shard: &usize| mask.is_some_and(|mask| mask.skipped[*shard]);
        let unasked = (0..self.node_addrs.len()).filter(skipped);
        self.check_counts(unasked, claims).await
    }

    /// The reader for a candidate scoring of a request whose filter rules out
    /// the shards of `mask`. Without one every shard has to answer for its
    /// counts: a shard that was scanned may have changed before the scan, and
    /// going away does not prove otherwise.
    pub(in crate::coordinator) fn ruling_out(
        &self,
        mask: Option<crate::placement::ShardMask>,
    ) -> Self {
        let mut reader = self.clone();
        reader.ruled_out = mask.map(Arc::new);
        reader
    }

    /// Refuse remembered statistics that one of `shards`, which the filter
    /// rules out, answers with another version than its claim. The request takes
    /// no row from these shards, only their counts, so one that cannot be reached, or says nothing within the
    /// version check timeout, is not lost to the request: the counts it gave
    /// stay in use, and the answer is whole. A later answer still corrects them. Under claims
    /// that name their rows nothing is asked. The request read those itself,
    /// and reading statistics needs every shard: a search that cannot use
    /// remembered ones is refused, or partial, without a shard ruled out too.
    async fn check_counts(
        &self,
        shards: impl Iterator<Item = usize>,
        claims: &[StatsClaim],
    ) -> Result<(), Status> {
        let version = TermStatsRequest {
            version_only: true,
            visibility: self.document_visibility.clone(),
            ..Default::default()
        };
        let deadline = self.fanout_deadline();
        let mut reads = tokio::task::JoinSet::new();
        for shard in shards {
            let settled = claims[shard].as_of().is_some() || self.leaves_alone(shard);
            if settled || self.shard_lost(shard) {
                continue;
            }
            let mut client = self.node_client(&self.node_addrs[shard])?;
            let request = self.stats_request_of(shard, version.clone());
            let asked = self.shard_call(shard, deadline).dispensable();
            let read = async move {
                let call = client.term_stats(request);
                asked.answer("statistics version", call).await
            };
            let heard = self.late_version(shard, claims[shard]);
            let read = self.version_in_time(&self.node_addrs[shard], None, read, heard);
            reads.spawn(async move { (shard, read.await) });
        }
        while let Some(read) = reads.join_next().await {
            let (shard, answer) = read
                .map_err(|error| Status::internal(format!("version read task failed: {error}")))?;
            let Some(answer) = answer else { continue };
            match answer {
                Ok(stats) if StatsClaim::just_read(&stats)? == claims[shard] => {}
                Ok(_) => {
                    return Err(stale_stats_epoch_status(format_args!(
                        "shard {shard}, which gives the search no row, changed since its \
                         statistics were read"
                    )))
                }
                Err(error) if may_degrade(shard_reason(&error)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Whether each shard of this request named the rows it held at the pin.
    pub(in crate::coordinator) fn names_pinned_rows(&self) -> bool {
        !self.has_clustered_vectors()
            && (0..self.node_addrs.len())
                .all(|shard| self.shard_lost(shard) || self.pinned_rows(shard).is_some())
    }

    /// Read every shard again and refuse an answer whose data moved under
    /// it, unless every read was of the pinned versions. A shard the request
    /// went on without holds nothing to compare; a shard that answered the
    /// query and cannot be read now fails it, since its rows can no longer be
    /// certified.
    pub(in crate::coordinator) async fn validate_read_versions(
        &self,
        reads: &[(String, StatsClaim)],
    ) -> Result<(), Status> {
        if self.reads_at_pin {
            return Ok(());
        }
        let held = |(shard, (_, claim)): (usize, &(String, StatsClaim))| {
            self.rules_out(shard).then_some(*claim)
        };
        let held: Vec<_> = reads.iter().enumerate().map(held).collect();
        let now = self.read_versions_or(false, &held).await?.versions;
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
