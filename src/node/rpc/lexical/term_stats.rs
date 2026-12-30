//! Live term and field statistics for coordinator-side global BM25.

use crate::node::*;

/// The answer for a field this shard does not hold: zeros, and `known: false`.
fn unknown_field_stats(field: &crate::pb::FieldTerms) -> crate::pb::FieldStats {
    crate::pb::FieldStats {
        sentences: false,
        total_doc_length: 0,
        doc_frequencies: vec![0; field.terms.len()],
        known: false,
        positions: false,
    }
}

/// The document rows one answer counts.
struct Counted<'a> {
    read: &'a RowsRead,
    /// The rows the shard holds, those past the read included.
    held: u32,
    visibility: Option<&'a crate::boolean_bits::Bits>,
}

impl Counted<'_> {
    fn has(&self, slot: u32) -> bool {
        self.in_read(slot)
            && self
                .visibility
                .is_none_or(|allow| allow.test(slot as usize))
    }

    fn in_read(&self, slot: u32) -> bool {
        self.read.end.is_none_or(|end| slot < end) && !self.read.is_deleted(slot as usize)
    }

    /// The held rows the read leaves out.
    fn left_out(&self) -> impl Iterator<Item = u32> + '_ {
        // Without deletes they are the rows past the read alone.
        let from = match self.read.deleted {
            Some(_) => 0,
            None => self.read.end.unwrap_or(self.held),
        };
        (from..self.held).filter(|slot| !self.in_read(*slot))
    }

    /// One field's total length and document frequencies.
    fn field(&self, index: &dyn Bm25Index, terms: &[String]) -> (u64, Vec<u32>) {
        let length = |slot: u32| u64::from(index.doc_length(slot));
        // What is left out is subtracted: summing the rest would read every
        // mapped length page.
        let total = match self.visibility {
            Some(_) => (0..self.held)
                .filter(|slot| self.has(*slot))
                .map(length)
                .sum(),
            None => index
                .total_doc_length()
                .saturating_sub(self.left_out().map(length).sum()),
        };
        let undeleted = self.visibility.is_none() && self.read.deleted.is_none();
        let df = |term: &String| {
            if undeleted {
                let past = self.read.end.map_or(0, |end| index.df_from(term, end));
                return index.df(term) - past;
            }
            let mut df = 0;
            index.for_each_doc_tf(term, &mut |doc, _| df += u32::from(self.has(doc)));
            df
        };
        (total, terms.iter().map(df).collect())
    }

    /// The documents with a posting in any field.
    fn documents(&self, store: &Bm25Shard) -> u64 {
        let views: Vec<_> = (0..store.field_count())
            .map(|field| store.field_view(field))
            .collect();
        let indexed = |slot: &u32| views.iter().any(|view| view.doc_length(*slot) > 0);
        if self.visibility.is_none() && self.read.deleted.is_none() {
            let past = self.left_out().filter(indexed).count() as u64;
            return store.doc_count().saturating_sub(past);
        }
        (0..self.held)
            .filter(|slot| self.has(*slot))
            .filter(indexed)
            .count() as u64
    }
}

/// `(doc_count, total_doc_length, doc_frequencies, field_stats)` over the
/// documents `counted`.
fn store_term_stats(
    req: &TermStatsRequest,
    store: &Bm25Shard,
    counted: &Counted<'_>,
) -> (u64, u64, Vec<u32>, Vec<crate::pb::FieldStats>) {
    // Per-field shares: a shard without a named field
    // answers zeros — that IS its share of the globals.
    let field_stats = req
        .fields
        .iter()
        .map(|ft| match store.field_index(&ft.field) {
            Some(fi) => {
                let view = store.field_view(fi);
                let (total_doc_length, doc_frequencies) = counted.field(view.as_ref(), &ft.terms);
                crate::pb::FieldStats {
                    sentences: store.field_has_sentences(fi),
                    total_doc_length,
                    doc_frequencies,
                    known: true,
                    positions: store.field_has_positions(fi),
                }
            }
            None => unknown_field_stats(ft),
        })
        .collect();
    let (total_doc_length, doc_frequencies) = counted.field(store.as_index(), &req.terms);
    (
        counted.documents(store),
        total_doc_length,
        doc_frequencies,
        field_stats,
    )
}

impl NodeServiceImpl {
    /// The document rows an authority filter admits, deleted ones among them.
    fn visible_documents(
        &self,
        guard: &ShardState,
        filter: &crate::pb::FilterExpr,
    ) -> Result<Option<crate::boolean_bits::Bits>, Status> {
        let store = guard.bm25.as_ref();
        let slots = store.map_or(0, |store| store.next_doc_id() as usize);
        let inputs = ShardFilterInputs {
            geo: &[],
            regions: &[],
            tree: Some(filter),
        };
        let pruning = self.knobs.segment_pruning();
        let (_, allow, _) = resolve_shard_filters(store, None, slots, inputs, pruning, None)?;
        Ok(allow)
    }

    /// What each of the prefixes `req` names finds in the shard as it stands.
    fn prefix_matches(
        &self,
        guard: &ShardState,
        req: &TermStatsRequest,
    ) -> Result<Vec<crate::pb::TermPrefixMatches>, Status> {
        let read = guard.rows_now();
        let found = |lookup: &crate::pb::TermPrefixLookup| {
            let (cap, view) = (lookup.cap as usize, req.visibility.as_ref());
            let shard = (guard, &read);
            let scan = self.scan_dictionary_at(shard, &lookup.field, &lookup.prefix, cap, view)?;
            Ok(crate::pb::TermPrefixMatches {
                terms: scan.entries.into_iter().map(|entry| entry.term).collect(),
                count: scan.count,
                known: scan.known,
            })
        };
        req.prefixes.iter().map(found).collect()
    }

    fn live_term_stats(
        &self,
        req: &TermStatsRequest,
    ) -> Result<Response<TermStatsResponse>, Status> {
        crate::visibility::validate_stats_request(req)?;
        let scope = crate::visibility::VisibilityScope::new(req.visibility.as_ref())?;
        let visibility_filter = req
            .visibility
            .as_ref()
            .and_then(|view| view.filter.as_ref());
        let guard = read_shard(&self.state);
        if req.version_only {
            let (_, visibility_columns_known) =
                filter_known_flags(guard.bm25.as_ref(), &[], visibility_filter);
            let prefix_matches = self.prefix_matches(&guard, req)?;
            return Ok(Response::new(TermStatsResponse {
                version_only: true,
                prefix_matches,
                stats_epoch: guard.stats_epoch,
                stats_incarnation: guard.stats_incarnation.bytes()?,
                visibility_fingerprint: scope.fingerprint().to_vec(),
                visibility_columns_known,
                rows: Some(guard.rows_as_of()?),
                ..Default::default()
            }));
        }
        let as_of = AsOf::named(req.as_of.as_ref(), self.config.slot_offset);
        let (read, stats_epoch) = match as_of {
            Some(_) => guard.rows_and_epoch(
                as_of,
                req.expected_stats_epoch,
                &req.expected_stats_incarnation,
            )?,
            None => (guard.rows_now(), guard.stats_epoch),
        };
        let (_, visibility_columns_known) =
            filter_known_flags(guard.bm25.as_ref(), &[], visibility_filter);
        let visibility = visibility_filter
            .map(|filter| self.visible_documents(&guard, filter))
            .transpose()?
            .flatten();
        let (doc_count, total_doc_length, doc_frequencies, field_stats) = match guard.bm25.as_ref()
        {
            Some(store) => {
                let counted = Counted {
                    read: &read,
                    held: store.next_doc_id(),
                    visibility: visibility.as_ref(),
                };
                store_term_stats(req, store, &counted)
            }
            None => (
                0,
                0,
                req.terms.iter().map(|_| 0).collect(),
                // No postings at all: this shard knows no field, which is
                // a different statement from "the field does not exist".
                req.fields.iter().map(unknown_field_stats).collect(),
            ),
        };
        Ok(Response::new(TermStatsResponse {
            version_only: false,
            doc_count,
            total_doc_length,
            doc_frequencies,
            field_stats,
            stats_epoch,
            stats_incarnation: guard.stats_incarnation.bytes()?,
            visibility_fingerprint: scope.fingerprint().to_vec(),
            visibility_columns_known,
            rows: Some(match &req.as_of {
                Some(named) => named.clone(),
                None => guard.rows_as_of()?,
            }),
            prefix_matches: Vec::new(),
            coverage: None,
            issues: Vec::new(),
        }))
    }

    pub(in crate::node::rpc) async fn handle_term_stats(
        &self,
        request: Request<TermStatsRequest>,
    ) -> Result<Response<TermStatsResponse>, Status> {
        crate::metrics::timed(Route::TermStats, request, |request| async move {
            let req = request.into_inner();
            if req.prefixes.is_empty() {
                return self.live_term_stats(&req);
            }
            let service = self.clone();
            tokio::task::spawn_blocking(move || service.live_term_stats(&req))
                .await
                .map_err(|e| Status::internal(format!("term stats task failed: {e}")))?
        })
        .await
    }
}
