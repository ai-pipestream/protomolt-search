//! Global term statistics, prefix expansion, and synonym expansion.

mod fused;

use super::*;
use crate::pb::QueryStage;

/// Maximum `TermPrefix` constraints accepted on one lexical field per query.
pub(crate) const MAX_QUERY_PREFIXES: usize = 32;

fn check_query_prefixes(prefixes: &[crate::pb::TermPrefix]) -> Result<(), Status> {
    if prefixes.len() > MAX_QUERY_PREFIXES {
        return Err(Status::invalid_argument(format!(
            "query takes at most {MAX_QUERY_PREFIXES} term prefixes per field, got {}",
            prefixes.len()
        )));
    }
    Ok(())
}

/// Analyze query text for one field, returning an empty analysis when text is
/// empty and prefix expansions are present, while preserving the analyzer's
/// empty-query refusal when no prefixes are supplied.
pub(super) async fn analyze_query(
    addr: &str,
    text: &str,
    spec: Option<&crate::pb::AnalysisSpec>,
    prefixes: &[crate::pb::TermPrefix],
) -> Result<crate::postings::AnalyzedField, Status> {
    check_query_prefixes(prefixes)?;
    if text.is_empty() && !prefixes.is_empty() {
        return Ok(crate::postings::AnalyzedDoc::body(Vec::new(), 0).into_body());
    }
    Ok(crate::analyzer::analyze_document(addr, text, spec)
        .await?
        .into_body())
}

/// Merged global stats for a fused multi-field query, with the per-node
/// epochs the shares were valid at (parallel to the node list).
pub(super) struct FusedGlobals {
    pub(super) doc_count: u64,
    /// Per field: global sum of that field's document lengths.
    pub(super) totals: Vec<u64>,
    /// Per field: global df per term, in that field's term order.
    pub(super) dfs: Vec<Vec<u32>>,
    pub(super) epochs: Vec<StatsClaim>,
    /// Number of primary shards the statistics were read from: every shard
    /// the request has not gone on without.
    pub(super) shards: usize,
    /// Number of primary shards whose field table contains each field.
    pub(super) known_shards: Vec<usize>,
    /// Number of primary shards whose field carries token positions;
    /// positional phrase queries require all shards to carry them.
    pub(super) positions_shards: Vec<usize>,
}

impl CoordinatorServiceImpl {
    /// Expand one field's analyzed query terms under the table (unless
    /// `off`) and the request's rules, through the coordinator's
    /// analysis backend; the added terms are appended to `terms`.
    pub(super) async fn expand_synonyms(
        &self,
        field: &str,
        spec: Option<&crate::pb::AnalysisSpec>,
        rules: &[crate::pb::SynonymRule],
        off: bool,
        terms: &mut Vec<String>,
    ) -> Result<Vec<crate::pb::SynonymExpansion>, Status> {
        if rules.is_empty() && (off || self.synonyms.as_ref().is_none_or(|t| t.is_empty())) {
            return Ok(Vec::new());
        }
        let addr = self.analysis_addr.clone().ok_or_else(|| {
            Status::unavailable("no analysis backend configured on the coordinator (analysis_addr)")
        })?;
        let analyze = move |text: String, spec: Option<crate::pb::AnalysisSpec>| {
            let addr = addr.clone();
            async move {
                let analyzed =
                    crate::analyzer::analyze_document(&addr, &text, spec.as_ref()).await?;
                let mut out: Vec<String> = Vec::new();
                for (term, _, _) in analyzed.into_body().terms {
                    if !out.contains(&term) {
                        out.push(term);
                    }
                }
                Ok(out)
            }
        };
        crate::synonyms::expand(
            self.synonyms.as_deref(),
            off,
            rules,
            field,
            spec,
            terms,
            analyze,
        )
        .await
    }

    /// Normalize each [`crate::pb::TermPrefix`] under `field`'s char filters,
    /// union dictionary matches across all shards, and append expansions to
    /// `terms`, failing with `InvalidArgument` if any shard or the union exceeds `cap`.
    pub(super) async fn expand_prefixes(
        &self,
        field: &str,
        spec: Option<&crate::pb::AnalysisSpec>,
        prefixes: &[crate::pb::TermPrefix],
        terms: &mut Vec<String>,
    ) -> Result<Vec<crate::pb::PrefixExpansion>, Status> {
        check_query_prefixes(prefixes)?;
        let mut out = Vec::with_capacity(prefixes.len());
        for prefix in prefixes {
            let cap = prefix_expansion_cap(prefix)?;
            let normalized = crate::analyzer::normalize_prefix(&prefix.prefix, spec)?;
            let replies = self.prefix_expansions(field, &normalized, cap).await?;
            let union = self.union_prefix_terms(replies, field, &normalized, cap)?;
            let expanded: Vec<String> = union.into_iter().collect();
            for term in &expanded {
                if !terms.contains(term) {
                    terms.push(term.clone());
                }
            }
            out.push(crate::pb::PrefixExpansion {
                field: field.to_string(),
                prefix: normalized,
                terms: expanded,
            });
        }
        Ok(out)
    }

    /// Each shard's dictionary matches for one normalized prefix. They are not
    /// remembered as the counts are, so this needs a shard that the filter of
    /// the request rules out as well.
    async fn prefix_expansions(
        &self,
        field: &str,
        normalized: &str,
        cap: usize,
    ) -> Result<Vec<(usize, crate::pb::ExpandTermPrefixResponse)>, Status> {
        let request = crate::pb::ExpandTermPrefixRequest {
            visibility: self.document_visibility.clone(),
            field: field.to_string(),
            prefix: normalized.to_string(),
            cap: cap as u32,
            as_of: None,
        };
        let ask = |shard, mut client: crate::link::NodeLink| {
            let request = crate::pb::ExpandTermPrefixRequest {
                as_of: self.pinned_rows(shard),
                ..request.clone()
            };
            async move { client.expand_term_prefix(request).await }
        };
        let shards = 0..self.node_addrs.len();
        self.ask_shards(QueryStage::Lexical, "prefix expansion", shards, ask)
            .await
            .map_err(|error| match self.ruled_out {
                Some(_) => said_of_prefixes(error),
                None => error,
            })
    }

    /// The union of the shards' dictionary matches, refusing a prefix that
    /// exceeds `cap` on one shard or across the fleet, or that no shard
    /// indexes.
    fn union_prefix_terms(
        &self,
        replies: Vec<(usize, crate::pb::ExpandTermPrefixResponse)>,
        field: &str,
        normalized: &str,
        cap: usize,
    ) -> Result<std::collections::BTreeSet<String>, Status> {
        let mut union = std::collections::BTreeSet::new();
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut visibility_known = vec![false; scope.column_count()];
        let mut known = false;
        for (shard, resp) in replies {
            scope.validate_echo(&resp.visibility_fingerprint, &resp.visibility_columns_known)?;
            for (known, present) in visibility_known
                .iter_mut()
                .zip(&resp.visibility_columns_known)
            {
                *known |= present;
            }
            if !resp.known {
                continue;
            }
            known = true;
            if resp.count as usize > cap {
                return Err(Status::invalid_argument(format!(
                    "prefix {normalized:?} on field {field:?} expands to {} terms on shard \
                     {shard}; the cap is {cap} (raise max_expansions up to \
                     {MAX_PREFIX_EXPANSIONS}, or lengthen the prefix)",
                    resp.count
                )));
            }
            union.extend(resp.terms);
        }
        self.check_visibility_columns(&visibility_known)?;
        if !known {
            return Err(Status::invalid_argument(format!(
                "no shard indexes field {field:?}; prefix {normalized:?} has no dictionary \
                 to expand in"
            )));
        }
        if union.len() > cap {
            return Err(Status::invalid_argument(format!(
                "prefix {normalized:?} on field {field:?} expands to {} terms across the \
                 fleet; the cap is {cap} (raise max_expansions up to \
                 {MAX_PREFIX_EXPANSIONS}, or lengthen the prefix)",
                union.len()
            )));
        }
        Ok(union)
    }

    /// GLOBAL BM25 corpus stats for `terms`, summed over per-node shares
    /// served from the stats cache wherever the cached epoch still
    /// stands; only nodes with a missing or incomplete share are asked.
    /// `fresh` bypasses the cache entirely — the retry path after a
    /// shard refused an epoch claim, which is today's uncached
    /// semantics. Also returns the per-node epochs the shares were
    /// valid at, for stamping onto the scoring requests as
    /// `expected_stats_epoch` (the enforcement that makes caching sound;
    /// see src/stats_cache.rs).
    ///
    /// A shard the request goes on without adds nothing to the sums and
    /// holds an empty claim. The scoring round scores under these sums as
    /// they stand, whichever shard fails it later.
    pub(crate) async fn body_stats(
        &self,
        terms: &[String],
        fresh: bool,
    ) -> Result<(CorpusStats, Vec<StatsClaim>), Status> {
        let n = self.node_addrs.len();
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut visibility_known = vec![false; scope.column_count()];
        let mut shares: Vec<Option<crate::stats_cache::BodyShare>> = vec![None; n];
        if !fresh {
            for (i, share) in shares.iter_mut().enumerate() {
                if self.stats_are_shared(i) {
                    let kept = self
                        .kept_counts(i)
                        .and_then(|kept| kept.body(terms, &scope));
                    let cached =
                        kept.or_else(|| self.stats_cache.lookup_body_scoped(i, terms, &scope));
                    *share = cached.and_then(|share| {
                        let epoch = self.claim_at_pin(i, share.epoch)?;
                        Some(crate::stats_cache::BodyShare { epoch, ..share })
                    });
                }
            }
        }
        let uncached: Vec<usize> = (0..n).filter(|i| shares[*i].is_none()).collect();
        let request = TermStatsRequest {
            version_only: false,
            visibility: self.document_visibility.clone(),
            terms: terms.to_vec(),
            fields: Vec::new(),
            ..Default::default()
        };
        for (i, resp) in self.read_term_stats(&uncached, request).await? {
            if resp.doc_frequencies.len() != terms.len() {
                return Err(Status::internal("shard stats df length mismatch"));
            }
            if self.stats_are_shared(i) {
                self.stats_cache
                    .store_scoped(i, terms, &[], &scope, &resp)?;
            }
            shares[i] = Some(crate::stats_cache::BodyShare {
                visibility_columns_known: resp.visibility_columns_known.clone(),
                epoch: StatsClaim::just_read(&resp)?,
                doc_count: resp.doc_count,
                total_doc_length: resp.total_doc_length,
                dfs: resp.doc_frequencies,
            });
        }
        let mut global = CorpusStats {
            doc_count: 0,
            total_doc_length: 0,
            dfs: vec![0; terms.len()],
        };
        let mut epochs = Vec::with_capacity(n);
        for share in shares {
            let Some(s) = share else {
                epochs.push(StatsClaim::default());
                continue;
            };
            for (known, present) in visibility_known.iter_mut().zip(&s.visibility_columns_known) {
                *known |= present;
            }
            global.doc_count += s.doc_count;
            global.total_doc_length += s.total_doc_length;
            for (acc, df) in global.dfs.iter_mut().zip(&s.dfs) {
                *acc += df;
            }
            epochs.push(s.epoch);
        }
        self.check_visibility_columns(&visibility_known)?;
        Ok((global, epochs))
    }

    /// Whether `shard`'s statistics are the same for every request, so the
    /// cache may hold them: not when the request goes on without the shard,
    /// or without a node below it.
    fn stats_are_shared(&self, shard: usize) -> bool {
        !self.shard_lost(shard) && self.left_out(shard).is_empty()
    }

    /// The claim of cached statistics as this request may use it: its pinned
    /// one when they are of that version, and none when they are of another.
    /// A shard the scoring leaves out has no other check of its share.
    pub(super) fn claim_at_pin(&self, shard: usize, cached: StatsClaim) -> Option<StatsClaim> {
        let pinned = self.query_read_versions.as_ref().map(|pins| pins[shard]);
        match pinned {
            Some(pinned) => (pinned == cached).then_some(pinned),
            None => Some(cached),
        }
    }

    /// `request` as `shard` is sent it: with the nodes below it this request
    /// goes on without, and the version held of it when there are any.
    pub(in crate::coordinator) fn stats_request_of(
        &self,
        shard: usize,
        mut request: TermStatsRequest,
    ) -> TermStatsRequest {
        request.left_out = self.left_out(shard);
        if let Some(claims) = self
            .query_read_versions
            .as_ref()
            .filter(|_| !request.left_out.is_empty())
        {
            request.expected_stats_epoch = claims[shard].epoch;
            request.expected_stats_incarnation = claims[shard].incarnation();
        }
        request
    }

    /// Read term statistics from each of `shards` the request still asks,
    /// in shard order: of the version it pinned. A shard that answers another
    /// one refuses the request, and the pinned one is not remembered any more.
    pub(super) async fn read_term_stats(
        &self,
        shards: &[usize],
        request: TermStatsRequest,
    ) -> Result<Vec<(usize, crate::pb::TermStatsResponse)>, Status> {
        let ask = |shard, mut client: crate::link::NodeLink| {
            self.stats_cache.note_fetch();
            let mut request = self.stats_request_of(shard, request.clone());
            if let Some((claim, rows)) = self.pinned_version(shard) {
                request.expected_stats_epoch = claim.epoch;
                request.expected_stats_incarnation = claim.incarnation();
                request.as_of = Some(rows);
            }
            async move { client.term_stats(request).await }
        };
        let shards = shards.iter().copied();
        let read = self
            .ask_shards(QueryStage::Lexical, "term statistics", shards, ask)
            .await?;
        let Some(pinned) = self.query_read_versions.as_ref() else {
            return Ok(read);
        };
        for (shard, stats) in &read {
            let claim = pinned[*shard];
            if StatsClaim::just_read(stats)? != claim {
                // A relay names no rows, so it answers as it stands now. Beside
                // counts of the pinned version these would be of two states.
                self.stats_cache.outdated(*shard, claim);
                return Err(crate::stats_identity::stale_stats_epoch_status(format!(
                    "shard {shard} answered statistics of another version than the one pinned; \
                     search again"
                )));
            }
        }
        Ok(read)
    }

    /// The BM25 parameters every lexical leaf scores under.
    pub fn bm25_params(&self) -> Bm25Params {
        self.bm25_params
    }

    /// Forget every cached term statistic (the stale-epoch retry).
    pub(crate) fn invalidate_stats(&self) {
        self.stats_cache.invalidate_all();
    }

    /// The distinct body terms of one lexical clause under `spec`, in
    /// first-occurrence order: the membership vocabulary of the clause.
    pub async fn analyze_terms(
        &self,
        text: &str,
        spec: Option<&crate::pb::AnalysisSpec>,
    ) -> Result<Vec<String>, Status> {
        if text.is_empty() {
            return Err(Status::invalid_argument("lexical clause text is empty"));
        }
        let addr = self.analysis_addr.clone().ok_or_else(|| {
            Status::unavailable("no analysis backend configured on the coordinator (analysis_addr)")
        })?;
        let analyzed = crate::analyzer::analyze_document(&addr, text, spec).await?;
        let mut terms = Vec::new();
        for (term, _, _) in analyzed.into_body().terms {
            if !terms.contains(&term) {
                terms.push(term);
            }
        }
        Ok(terms)
    }
}

fn prefix_expansion_cap(prefix: &crate::pb::TermPrefix) -> Result<usize, Status> {
    let cap = match prefix.max_expansions {
        0 => DEFAULT_PREFIX_EXPANSIONS,
        n if n as usize > MAX_PREFIX_EXPANSIONS => {
            return Err(Status::invalid_argument(format!(
                "prefix {:?}: max_expansions {n} exceeds the maximum \
                 {MAX_PREFIX_EXPANSIONS}",
                prefix.prefix
            )))
        }
        n => n as usize,
    };
    Ok(cap)
}

/// `error` of a shard, for a request that goes on without the shards its filter
/// rules out in all it asks but this.
fn said_of_prefixes(error: Status) -> Status {
    let message = format!(
        "{}; the words that begin with a prefix are read from every shard, also from \
         one that the filter rules out",
        error.message()
    );
    Status::with_details_and_metadata(
        error.code(),
        message,
        error.details().to_vec().into(),
        error.metadata().clone(),
    )
}
