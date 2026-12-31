//! The words that begin with a prefix: which a request needs, what the shards
//! found, and their union.

use super::*;
use crate::pb::{ExpandTermPrefixResponse, TermPrefixLookup, TermPrefixMatches};

/// Maximum `TermPrefix` constraints accepted on one lexical field per query.
const MAX_QUERY_PREFIXES: usize = 32;

pub(super) fn check_query_prefixes(prefixes: &[crate::pb::TermPrefix]) -> Result<(), Status> {
    if prefixes.len() > MAX_QUERY_PREFIXES {
        return Err(Status::invalid_argument(format!(
            "query takes at most {MAX_QUERY_PREFIXES} term prefixes per field, got {}",
            prefixes.len()
        )));
    }
    Ok(())
}

/// The words a request lists from its shards' dictionaries, asked for with the
/// versions it pins: at a version they stand still, so the shard that tells the
/// one can tell the other.
#[derive(Clone, Default)]
pub(in crate::coordinator) struct PrefixLookups {
    asked: Vec<TermPrefixLookup>,
    /// What each shard told, in the order of `asked`; none for a shard that did
    /// not answer the version read.
    found: Vec<Option<Vec<TermPrefixMatches>>>,
}

impl PrefixLookups {
    /// What to ask with a version read.
    pub(in crate::coordinator) fn asked(&self) -> &[TermPrefixLookup] {
        &self.asked
    }

    /// These lookups with what the shards told.
    pub(in crate::coordinator) fn answered(
        &self,
        found: Vec<Option<Vec<TermPrefixMatches>>>,
    ) -> Self {
        Self {
            asked: self.asked.clone(),
            found,
        }
    }

    fn found(&self, shard: usize, lookup: &TermPrefixLookup) -> Option<&TermPrefixMatches> {
        let told = self.found.get(shard)?.as_ref()?;
        told.get(self.asked.iter().position(|asked| asked == lookup)?)
    }
}

/// The prefixes one field of a request carries: the field, its analysis and
/// the prefixes.
pub(in crate::coordinator) type FieldPrefixes<'a> = (
    &'a str,
    Option<&'a crate::pb::AnalysisSpec>,
    &'a [crate::pb::TermPrefix],
);

impl CoordinatorServiceImpl {
    /// This request, which reads the words of `fields` together with the
    /// versions it pins. A prefix that cannot be looked up is left out: the
    /// expansion refuses it, in its turn among the request's other faults.
    pub(in crate::coordinator) fn listing<'a>(
        &self,
        fields: impl IntoIterator<Item = FieldPrefixes<'a>>,
    ) -> Self {
        let mut asked: Vec<TermPrefixLookup> = Vec::new();
        for (field, spec, prefixes) in fields {
            for prefix in prefixes.iter().take(MAX_QUERY_PREFIXES) {
                match prefix_lookup(field, spec, prefix) {
                    Ok(lookup) if !asked.contains(&lookup) => asked.push(lookup),
                    Ok(_) | Err(_) => {}
                }
            }
        }
        let mut reader = self.clone();
        reader.prefix_lookups = Arc::new(PrefixLookups {
            asked,
            found: Vec::new(),
        });
        reader
    }

    /// The prefixes a version read asks for: only one that pins needs them.
    pub(in crate::coordinator) fn lookups_for(
        &self,
        pinning: bool,
    ) -> &[crate::pb::TermPrefixLookup] {
        match pinning {
            true => self.prefix_lookups.asked(),
            false => &[],
        }
    }

    /// Normalize each [`crate::pb::TermPrefix`] under `field`'s char filters,
    /// union dictionary matches across all shards, and append expansions to
    /// `terms`, failing with `InvalidArgument` if any shard or the union exceeds `cap`.
    pub(in crate::coordinator) async fn expand_prefixes(
        &self,
        field: &str,
        spec: Option<&crate::pb::AnalysisSpec>,
        prefixes: &[crate::pb::TermPrefix],
        terms: &mut Vec<String>,
    ) -> Result<Vec<crate::pb::PrefixExpansion>, Status> {
        check_query_prefixes(prefixes)?;
        let mut out = Vec::with_capacity(prefixes.len());
        for prefix in prefixes {
            let lookup = prefix_lookup(field, spec, prefix)?;
            let replies = self.prefix_expansions(&lookup).await?;
            if replies.is_empty() {
                // With every shard gone no field is known.
                self.require_an_answer()?;
            }
            let union = union_prefix_terms(replies, &lookup)?;
            let expanded: Vec<String> = union.into_iter().collect();
            for term in &expanded {
                if !terms.contains(term) {
                    terms.push(term.clone());
                }
            }
            out.push(crate::pb::PrefixExpansion {
                field: field.to_string(),
                prefix: lookup.prefix,
                terms: expanded,
            });
        }
        Ok(out)
    }

    /// Each shard's dictionary matches for one normalized prefix: as told with
    /// its version, or asked now. They are not remembered as the counts are, so
    /// this needs a shard that the filter of the request rules out as well.
    async fn prefix_expansions(
        &self,
        lookup: &TermPrefixLookup,
    ) -> Result<Vec<(usize, TermPrefixMatches)>, Status> {
        let (mut answers, mut unread) = (Vec::new(), Vec::new());
        for shard in 0..self.node_addrs.len() {
            match self.prefix_lookups.found(shard, lookup) {
                Some(found) => answers.push((shard, found.clone())),
                None => unread.push(shard),
            }
        }
        if unread.is_empty() {
            return Ok(answers);
        }
        let (unnamed, unread): (Vec<_>, Vec<_>) = unread
            .into_iter()
            .partition(|shard| self.pins_no_rows(*shard));
        let ask = |shard, mut client: crate::link::NodeLink| {
            let request = crate::pb::ExpandTermPrefixRequest {
                visibility: self.document_visibility.clone(),
                field: lookup.field.clone(),
                prefix: lookup.prefix.clone(),
                cap: lookup.cap,
                as_of: self.pinned_rows(shard),
            };
            async move { client.expand_term_prefix(request).await }
        };
        let said = |error| match self.ruled_out {
            Some(_) => said_of_prefixes(error),
            None => error,
        };
        let asked = self.ask_shards(QueryStage::Lexical, "prefix expansion", unread, ask);
        let mut replies = asked.await.map_err(said)?;
        let checked = self.words_at_the_pin(unnamed, lookup).await;
        replies.extend(checked.map_err(said)?);
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut columns = vec![false; scope.column_count()];
        for (_, reply) in &replies {
            scope.validate_echo(
                &reply.visibility_fingerprint,
                &reply.visibility_columns_known,
            )?;
            let present = columns.iter_mut().zip(&reply.visibility_columns_known);
            present.for_each(|(known, present)| *known |= present);
        }
        // Of the others the version read checked them.
        if answers.is_empty() {
            self.check_visibility_columns(&columns)?;
        }
        answers.extend(replies.into_iter().map(|(shard, reply)| {
            let found = TermPrefixMatches {
                terms: reply.terms,
                count: reply.count,
                known: reply.known,
            };
            (shard, found)
        }));
        answers.sort_by_key(|(shard, _)| *shard);
        Ok(answers)
    }

    /// Whether this request pinned `shard` at a version that names no rows. A
    /// relay has none to name, so it answers every call as it stands now.
    fn pins_no_rows(&self, shard: usize) -> bool {
        self.query_read_versions.is_some() && self.pinned_rows(shard).is_none()
    }

    /// What `shards` find for `lookup`, asked for together with their versions,
    /// which are to be the pinned ones.
    async fn words_at_the_pin(
        &self,
        shards: Vec<usize>,
        lookup: &TermPrefixLookup,
    ) -> Result<Vec<(usize, ExpandTermPrefixResponse)>, Status> {
        let request = TermStatsRequest {
            version_only: true,
            visibility: self.document_visibility.clone(),
            prefixes: vec![lookup.clone()],
            ..Default::default()
        };
        let mut words = Vec::with_capacity(shards.len());
        for (shard, told) in self.read_term_stats(&shards, request).await? {
            crate::visibility::validate_stats_mode(true, &told)?;
            crate::visibility::validate_prefix_matches(1, &told)?;
            let found = told.prefix_matches.into_iter().next().unwrap_or_default();
            let found = ExpandTermPrefixResponse {
                terms: found.terms,
                count: found.count,
                known: found.known,
                visibility_fingerprint: told.visibility_fingerprint,
                visibility_columns_known: told.visibility_columns_known,
            };
            words.push((shard, found));
        }
        Ok(words)
    }
}

/// The lookup of `prefix` in the dictionary of `field`, normalized under the
/// field's char filters.
fn prefix_lookup(
    field: &str,
    spec: Option<&crate::pb::AnalysisSpec>,
    prefix: &crate::pb::TermPrefix,
) -> Result<TermPrefixLookup, Status> {
    let cap = prefix_expansion_cap(prefix)?;
    Ok(TermPrefixLookup {
        field: field.to_string(),
        prefix: crate::analyzer::normalize_prefix(&prefix.prefix, spec)?,
        cap: cap as u32,
    })
}

/// The union of the shards' dictionary matches, refusing a prefix that
/// exceeds `cap` on one shard or across the fleet, or that no shard
/// indexes.
fn union_prefix_terms(
    replies: Vec<(usize, TermPrefixMatches)>,
    lookup: &TermPrefixLookup,
) -> Result<std::collections::BTreeSet<String>, Status> {
    let (field, normalized, cap) = (&lookup.field, &lookup.prefix, lookup.cap as usize);
    let mut union = std::collections::BTreeSet::new();
    let mut known = false;
    for (shard, resp) in replies {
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
