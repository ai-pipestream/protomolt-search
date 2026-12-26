//! The steps before the group walk: binding checks, the row universe, the
//! caller's authority, lexical memberships, and the filter domains.

use super::*;
use crate::boolean_bits::Bits;

/// The name of the field a lexical leaf reads.
fn lexical_field(leaf: &crate::pb::BooleanPlanLexical) -> &str {
    match leaf.field.as_str() {
        "" => "body",
        field => field,
    }
}

/// The store's index of the field a lexical leaf reads.
pub(in crate::node) fn lexical_field_index(
    store: &Bm25Shard,
    leaf: &crate::pb::BooleanPlanLexical,
) -> Result<usize, Status> {
    if leaf.field.is_empty() {
        return Ok(0);
    }
    store.field_index(&leaf.field).ok_or_else(|| {
        Status::failed_precondition(format!(
            "lexical field {:?} is absent from this shard; a phrase cannot be served on \
             part of the fleet",
            leaf.field
        ))
    })
}

pub(super) fn check_leaf_bindings(
    guard: &ShardState,
    req: &crate::pb::BooleanShardRequest,
) -> Result<(), Status> {
    for leaf in &req.leaves {
        match leaf.leaf.as_ref() {
            Some(crate::pb::boolean_plan_leaf::Leaf::Lexical(leaf)) => {
                guard.check_query_analysis(lexical_field(leaf), leaf.analysis_fingerprint)?
            }
            Some(crate::pb::boolean_plan_leaf::Leaf::Dense(leaf)) => {
                guard.vector_binding(&leaf.field, &leaf.embedding_model)?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// The universe is the shard's rows: the lexical store's documents
/// (some without a vector) and the provider's vectors (some without a
/// document yet), whichever reaches further.
pub(super) fn universe(guard: &ShardState) -> usize {
    guard
        .bm25
        .as_ref()
        .map_or(0, |store| store.next_doc_id() as usize)
        .max(guard.index.as_ref().map_or(0, VectorIndex::len))
        .max(
            guard
                .exact_vectors
                .as_ref()
                .map_or(0, ExactVectorStore::len),
        )
}

/// The live rows the request's visibility view admits, over a universe of
/// `n` rows of which the first `docs` hold a document.
pub(super) fn shard_authority(
    guard: &ShardState,
    req: &crate::pb::BooleanShardRequest,
    deleted: &Option<Arc<Vec<u64>>>,
    (n, docs): (usize, usize),
    prune_enabled: bool,
) -> Result<Bits, Status> {
    let mut authority = Bits::live(deleted.as_deref().map(Vec::as_slice), n);
    if let Some(view) = &req.visibility {
        let (_, allowed, _) = resolve_shard_filters(
            guard.bm25.as_ref(),
            deleted.clone(),
            n,
            ShardFilterInputs {
                geo: &[],
                regions: &[],
                tree: view.filter.as_ref(),
            },
            prune_enabled,
            None,
        )?;
        if let Some(allowed) = allowed {
            authority.and_with(&allowed);
        }
        authority.and_with(&Bits::prefix(n, docs));
    }
    Ok(authority)
}

/// Lexical leaves resolve in the pre-pass: the cheapest membership
/// (a postings walk) and the filters' narrowing source. Dense and
/// filter leaves resolve when the group walk reaches them, so a
/// group whose MUST intersection is already empty never pays them.
pub(super) struct LexicalPrepass<'a> {
    pub(super) guard: &'a ShardState,
    pub(super) n: usize,
    pub(super) prune_enabled: bool,
    pub(super) authority: &'a Bits,
    pub(super) positive: &'a [bool],
}

impl LexicalPrepass<'_> {
    pub(super) fn resolve(
        &self,
        req: &crate::pb::BooleanShardRequest,
        prune: &mut crate::segment_prune::PruneStats,
    ) -> Result<Vec<LeafSlot>, Status> {
        use crate::pb::boolean_plan_leaf::Leaf as L;
        let mut leaves: Vec<LeafSlot> = Vec::with_capacity(req.leaves.len());
        for (index, leaf) in req.leaves.iter().enumerate() {
            match leaf.leaf.as_ref() {
                Some(L::Filter(_)) | Some(L::Dense(_)) => leaves.push(LeafSlot::Todo),
                Some(L::Lexical(lexical)) => {
                    let mut bits = self.lexical_members(lexical, prune)?;
                    bits.and_with(self.authority);
                    leaves.push(LeafSlot::Done(EvaluatedLeaf {
                        membership: bits,
                        positive: self.positive[index],
                        filter_known: None,
                        filter_recheck: None,
                    }));
                }
                None => {
                    return Err(Status::invalid_argument(format!(
                        "Boolean plan leaf {index} has no kind"
                    )))
                }
            }
        }
        Ok(leaves)
    }

    /// The undeleted rows holding any of the leaf's terms in its field and,
    /// for a phrase, its window.
    fn lexical_members(
        &self,
        leaf: &crate::pb::BooleanPlanLexical,
        prune: &mut crate::segment_prune::PruneStats,
    ) -> Result<Bits, Status> {
        let mut bits = Bits::empty(self.n);
        let terms = &leaf.terms;
        let Some(store) = self.guard.bm25.as_ref().filter(|_| !terms.is_empty()) else {
            return Ok(bits);
        };
        let field = lexical_field_index(store, leaf)?;
        let mask = self.lacking_segments(store, field, terms, prune);
        let view = match &mask {
            Some(mask) => store.field_view_masked(field, mask),
            None => store.field_view(field),
        };
        let index = view.as_ref();
        for term in terms {
            index.for_each_doc_tf(term, &mut |doc_id, _tf| {
                let slot = doc_id as usize;
                if slot < self.n && !self.guard.live_docs.is_deleted(slot) {
                    bits.set(slot);
                }
            });
        }
        if let Some(phrase) = &leaf.phrase {
            if !index.has_positions() {
                return Err(Status::failed_precondition(format!(
                    "field {:?} has no token positions on this shard; a phrase or slop \
                     query needs --position-fields and a rebuilt generation",
                    lexical_field(leaf)
                )));
            }
            let gate = crate::filter::PhraseGate::new(index, terms, phrase)
                .map_err(Status::invalid_argument)?;
            let outside: Vec<usize> = bits
                .iter()
                .filter(|&slot| !self.authority.test(slot) || !gate.passes(slot as u32))
                .collect();
            for slot in outside {
                bits.clear(slot);
            }
        }
        Ok(bits)
    }

    /// The parts to read when some sealed segments hold none of `terms` in
    /// `field`, and so no member; `None` reads them all.
    fn lacking_segments(
        &self,
        store: &Bm25Shard,
        field: usize,
        terms: &[String],
        prune: &mut crate::segment_prune::PruneStats,
    ) -> Option<Arc<[bool]>> {
        let Bm25Shard::Segmented(segmented) = store else {
            return None;
        };
        let lacking = segmented.parts_lacking_terms(field, terms);
        let skipped = lacking.iter().filter(|&&lacks| lacks).count() as u32;
        let pruned = self.prune_enabled && skipped > 0;
        prune.add(crate::segment_prune::PruneStats {
            segments_total: lacking.len() as u32,
            segments_skipped: if pruned { skipped } else { 0 },
        });
        pruned.then(|| lacking.iter().map(|&lacks| !lacks).collect())
    }
}

/// Each filter leaf's narrowed domain; `None` keeps the leaf whole-shard.
pub(super) fn filter_domains(
    req: &crate::pb::BooleanShardRequest,
    root: &crate::pb::BooleanPlanGroup,
    leaves: &[LeafSlot],
) -> Result<Vec<Option<Bits>>, Status> {
    let mut domains: Vec<Option<Bits>> = vec![None; req.leaves.len()];
    if boolean_filter_domain_enabled() {
        let mut bounded: Vec<Option<Bits>> = vec![None; req.leaves.len()];
        let mut unbounded = vec![false; req.leaves.len()];
        filter_leaf_domains(req, root, None, leaves, &mut bounded, &mut unbounded, 1)?;
        for (index, domain) in bounded.into_iter().enumerate() {
            if !unbounded[index] {
                domains[index] = domain;
            }
        }
    }
    Ok(domains)
}
