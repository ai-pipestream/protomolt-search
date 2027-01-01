//! Read-path admission over one shard guard: vector bindings, receipts,
//! scan filters and query-analysis checks.

use super::*;

/// What one request reads from a shard's vectors: the field it names, absent
/// only when the request runs no vector leg, the embedding model its query
/// vector came from, and its admitted read context.
#[derive(Clone, Copy)]
pub(in crate::node) struct VectorRead<'a> {
    pub(in crate::node) field: Option<&'a str>,
    pub(in crate::node) model: &'a str,
    pub(in crate::node) context: Option<&'a crate::pb::VectorReadContext>,
    /// The version of the rows to read; the current one when absent.
    pub(in crate::node) as_of: Option<AsOf<'a>>,
}

impl<'a> VectorRead<'a> {
    /// A scan: the vector leg always runs.
    pub(in crate::node) fn scan(
        field: &'a str,
        model: &'a str,
        context: Option<&'a crate::pb::VectorReadContext>,
    ) -> Self {
        Self::leg(true, field, model, context)
    }

    /// The scan a stream search's Start asks for.
    pub(in crate::node) fn of_stream(
        start: &'a crate::pb::StartStreamSearch,
        slot_offset: u64,
    ) -> Self {
        Self {
            as_of: AsOf::named(start.as_of.as_ref(), slot_offset),
            ..Self::scan(
                &start.vector_field,
                &start.embedding_model,
                start.read_context.as_ref(),
            )
        }
    }

    /// The scan a shard search's Start asks for.
    pub(in crate::node) fn of_shard(
        start: &'a crate::pb::StartShardSearch,
        slot_offset: u64,
    ) -> Self {
        Self {
            as_of: AsOf::named(start.as_of.as_ref(), slot_offset),
            ..Self::scan(
                &start.vector_field,
                &start.embedding_model,
                start.read_context.as_ref(),
            )
        }
    }

    /// The vector leg of a hybrid shard request.
    pub(in crate::node) fn of_legs(req: &'a crate::pb::ShardLegsRequest, slot_offset: u64) -> Self {
        Self {
            as_of: AsOf::named(req.as_of.as_ref(), slot_offset),
            ..Self::leg(
                req.k > 0 && !req.vector.is_empty(),
                &req.vector_field,
                &req.embedding_model,
                req.read_context.as_ref(),
            )
        }
    }

    /// The vector leg of a shard that fuses both legs itself.
    pub(in crate::node) fn of_hybrid(
        req: &'a crate::pb::HybridShardRequest,
        slot_offset: u64,
    ) -> Self {
        Self {
            as_of: AsOf::named(req.as_of.as_ref(), slot_offset),
            ..Self::leg(
                req.k > 0 && !req.vector.is_empty(),
                &req.vector_field,
                &req.embedding_model,
                req.read_context.as_ref(),
            )
        }
    }

    /// A request whose vector leg is optional names a field whenever the leg
    /// runs; a name given without a leg is still checked.
    pub(in crate::node) fn leg(
        runs: bool,
        field: &'a str,
        model: &'a str,
        context: Option<&'a crate::pb::VectorReadContext>,
    ) -> Self {
        Self {
            field: (runs || !field.is_empty()).then_some(field),
            model,
            context,
            as_of: None,
        }
    }
}

impl ShardState {
    /// Resolve from the durable generation, never from a caller's field grant.
    /// The read names the field and the embedding model its query vector
    /// came from; both must be this shard's.
    pub(in crate::node) fn vector_binding(
        &self,
        field: &str,
        model: &str,
    ) -> Result<Option<crate::pb::MappedVectorBinding>, Status> {
        if field.is_empty() {
            return Err(Status::invalid_argument("a vector read requires a field"));
        }
        if model.is_empty() {
            return Err(Status::invalid_argument(
                "a vector read requires an embedding_model",
            ));
        }
        let binding = self.stored_vector_binding()?;
        if let Some(held) = &binding {
            self.check_bound_vector(held)?;
        }
        if self.vector_field != field {
            return Err(Status::failed_precondition(format!(
                "vector field {field:?} is not the one this shard declares"
            )));
        }
        let held = binding
            .as_ref()
            .and_then(|bound| bound.embedding.as_ref())
            .or(self.vector_embedding.as_ref());
        match held {
            Some(held) if held.model == model => Ok(binding),
            Some(held) => Err(Status::failed_precondition(format!(
                "the query vector came from embedding model {model:?}, but vector field \
                 {field:?} holds {}",
                crate::mapped_vector::describe(held)
            ))),
            None => Err(Status::failed_precondition(format!(
                "vector field {field:?} declares no embedding, so the query vector's model \
                 {model:?} cannot be confirmed; start the node with --vector-embedding-*"
            ))),
        }
    }

    /// A mapped binding and the node's own setting must name the same vector
    /// field: neither takes precedence over the other.
    pub(crate) fn check_bound_vector_field(&self, bound: &str) -> Result<(), Status> {
        if self.vector_field == bound {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "the mapped binding names vector field {bound:?}, but this node declares {:?} \
             (--vector-field); start the node with the binding's name",
            self.vector_field
        )))
    }

    /// A mapped binding and the node's settings must name the same field
    /// and state the same embedding.
    pub(crate) fn check_bound_vector(
        &self,
        bound: &crate::pb::MappedVectorBinding,
    ) -> Result<(), Status> {
        self.check_bound_vector_field(&bound.field)?;
        self.check_bound_embedding(bound)
    }

    /// A mapped binding and the node's settings must state the same
    /// embedding, when both state one.
    pub(crate) fn check_bound_embedding(
        &self,
        bound: &crate::pb::MappedVectorBinding,
    ) -> Result<(), Status> {
        let (Some(node), Some(held)) = (&self.vector_embedding, &bound.embedding) else {
            return Ok(());
        };
        if node == held {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "the mapped binding holds embedding {}, but this node states {} \
             (--vector-embedding-*); start the node with the binding's embedding",
            crate::mapped_vector::describe(held),
            crate::mapped_vector::describe(node)
        )))
    }

    /// Check the binding this shard already holds against the node's settings.
    pub(crate) fn check_declared_vector_field(&self) -> Result<(), Status> {
        match self.stored_vector_binding()? {
            Some(held) => self.check_bound_vector(&held),
            None => Ok(()),
        }
    }

    /// An `AddVectors` batch names the model its vectors came from, and it
    /// must be the one this shard's vector field holds.
    pub(crate) fn check_write_model(&self, model: &str) -> Result<(), Status> {
        if model.is_empty() {
            return Err(Status::invalid_argument(
                "an AddVectorsRequest with vectors requires an embedding_model",
            ));
        }
        match self.stated_embedding()? {
            Some(held) if held.model == model => Ok(()),
            Some(held) => Err(Status::failed_precondition(format!(
                "the vectors came from embedding model {model:?}, but vector field {:?} \
                 holds {}",
                self.vector_field,
                crate::mapped_vector::describe(&held)
            ))),
            None => Err(Status::failed_precondition(format!(
                "vector field {:?} declares no embedding, so vectors of model {model:?} \
                 cannot be confirmed; start the node with --vector-embedding-*",
                self.vector_field
            ))),
        }
    }

    /// The embedding the shard's vector field holds: the binding's when the
    /// shard is bound, else the one the node states.
    pub(crate) fn stated_embedding(&self) -> Result<Option<crate::pb::VectorEmbedding>, Status> {
        Ok(match self.stored_vector_binding()? {
            Some(bound) => bound.embedding,
            None => self.vector_embedding.clone(),
        })
    }

    pub(crate) fn stored_vector_binding(
        &self,
    ) -> Result<Option<crate::pb::MappedVectorBinding>, Status> {
        let binding = self
            .mapped_binding
            .as_ref()
            .map(|stored| {
                crate::mapped_vector::decode(&stored.vector_binding, &stored.plan_fingerprint)
                    .map_err(|error| {
                        Status::failed_precondition(format!(
                            "invalid stored vector binding: {}",
                            error.message()
                        ))
                    })
            })
            .transpose()?
            .flatten();
        if let Some(binding) = &binding {
            // A Matryoshka shard stores a prefix of the model's dimensions; the
            // exact stored width is checked where the node's settings are known
            // (`NodeServiceImpl::check_store_dimension`). No store is wider.
            if self
                .vector_store_dims()
                .any(|dim| dim > binding.declared_dimensions as usize)
            {
                return Err(Status::failed_precondition(
                    "vector shape disagrees with its durable field binding",
                ));
            }
        }
        Ok(binding)
    }

    /// The dimension of each vector store this shard holds.
    pub(crate) fn vector_store_dims(&self) -> impl Iterator<Item = usize> {
        [
            self.index.as_ref().and_then(|index| index.dim_opt()),
            self.exact_vectors.as_ref().and_then(|exact| exact.dim()),
        ]
        .into_iter()
        .flatten()
    }

    /// Check the named field and fix the rows of the read, then capture proof
    /// of the physical view before any scan data is emitted.
    pub(in crate::node) fn vector_read_receipt(
        &self,
        read: VectorRead<'_>,
    ) -> Result<(RowsRead, Option<crate::pb::VectorReadReceipt>), Status> {
        let vector_binding = match read.field {
            Some(field) => self.vector_binding(field, read.model)?,
            None => self.stored_vector_binding()?,
        };
        let Some(context) = read.context else {
            let slot_offset = read.as_of.map_or(0, |named| named.slot_offset);
            let rows = self.rows_for(read.as_of.map(|named| named.rows), 0, &[], slot_offset)?;
            return Ok((rows, None));
        };
        let scope = crate::visibility::VisibilityScope::new(context.visibility.as_ref())?;
        let (rows, stats_epoch) = self.rows_and_epoch(
            read.as_of,
            context.expected_stats_epoch,
            &context.expected_stats_incarnation,
        )?;
        let (_, visibility_columns_known) = filter_known_flags(
            self.bm25.as_ref(),
            &[],
            context
                .visibility
                .as_ref()
                .and_then(|view| view.filter.as_ref()),
        );
        let receipt = crate::pb::VectorReadReceipt {
            vector_binding,
            stats_epoch,
            stats_incarnation: self.stats_incarnation.bytes()?,
            visibility_fingerprint: scope.fingerprint().to_vec(),
            visibility_columns_known,
        };
        Ok((rows, Some(receipt)))
    }

    pub(in crate::node) fn vector_scan_filters(
        &self,
        rows: usize,
        geo_filters: &[crate::pb::GeoFilter],
        geo_regions: &[crate::geo::GeoRegion],
        user: Option<&crate::pb::FilterExpr>,
        read: VectorRead<'_>,
        prune: bool,
    ) -> Result<(ResolvedShardFilters, Option<crate::pb::VectorReadReceipt>), Status> {
        let (at, receipt) = self.vector_read_receipt(read)?;
        let visibility = read.context.and_then(|context| context.visibility.as_ref());
        let filtered = !geo_filters.is_empty() || user.is_some();
        if filtered && visibility.is_none() {
            at.check_documents_beside(rows)?;
        }
        let combined = crate::visibility::intersect_filter(visibility, user.cloned())?;
        let (mut filter, mut allow, stats) = resolve_shard_filters(
            self.bm25.as_ref(),
            at.deleted.clone(),
            rows,
            ShardFilterInputs {
                geo: geo_filters,
                regions: geo_regions,
                tree: combined.as_ref(),
            },
            prune,
            None,
        )?;
        if at.end.is_some() {
            filter.get_or_insert_with(Default::default).end = at.end;
        }
        if visibility.is_some() {
            // An absent authority column is not permission to include a vector
            // with no document metadata, even for an IS MISSING predicate.
            let documents = at.documents(self);
            let allow = allow.get_or_insert_with(|| crate::boolean_bits::Bits::full(rows));
            allow.clear_range(documents, rows);
        }
        if let Some(end) = at
            .vector_end
            .map(|end| end as usize)
            .filter(|end| *end < rows)
        {
            match allow.as_mut() {
                Some(allow) => allow.clear_range(end, rows),
                None => allow = Some(crate::boolean_bits::Bits::prefix(rows, end)),
            }
        }
        Ok(((filter, allow, stats), receipt))
    }

    /// Evaluate authority predicates only for requested slots of `read`, the
    /// ones below `rows`. Candidate
    /// bookkeeping stays proportional to the request, not the whole corpus.
    pub(in crate::node) fn visible_candidate_slots(
        &self,
        read: &RowsRead,
        visibility: Option<&crate::pb::DocumentVisibility>,
        ids: &[u64],
        offset: u64,
        rows: usize,
    ) -> Result<Vec<usize>, Status> {
        let restricted = visibility.is_some();
        let store = self.bm25.as_ref();
        let predicate = visibility.and_then(|view| view.filter.as_ref());
        let filter = crate::filter::DocFilter {
            end: None,
            pred: match (predicate, store) {
                (Some(predicate), Some(store)) => Some(store.resolve_filter(predicate)?),
                _ => None,
            },
            ..Default::default()
        };
        let documents = read.documents(self);
        let admits = |slot: usize| -> bool {
            !read.is_deleted(slot)
                && (!restricted
                    || store.is_some_and(|store| {
                        slot < documents && filter.passes(slot as u32, &ShardNumericRead(store))
                    }))
        };
        if ids.is_sorted() {
            let lo = ids.partition_point(|&id| id < offset);
            let tail = &ids[lo..];
            let hi = tail
                .partition_point(|&id| usize::try_from(id - offset).is_ok_and(|slot| slot < rows));
            let owned = &tail[..hi];
            let mut out = Vec::with_capacity(owned.len());
            let mut prev = None;
            for &id in owned {
                if prev.replace(id) != Some(id) {
                    let slot = (id - offset) as usize;
                    if admits(slot) {
                        out.push(slot);
                    }
                }
            }
            return Ok(out);
        }
        let mut seen = std::collections::HashSet::new();
        Ok(ids
            .iter()
            .filter_map(|&id| {
                let slot = usize::try_from(id.checked_sub(offset)?).ok()?;
                (slot < rows && seen.insert(slot) && admits(slot)).then_some(slot)
            })
            .collect())
    }

    /// Check under the postings read guard. A binding also pins fields with
    /// no rows yet; a field name alone does not establish term identity.
    pub(in crate::node) fn check_query_analysis(
        &self,
        field: &str,
        offered: u64,
    ) -> Result<(), Status> {
        let explicit = self
            .mapped_binding
            .as_ref()
            .filter(|binding| !binding.analysis_sha.is_empty());
        let bound = match explicit {
            Some(binding) => crate::mapped_analysis::decode_contract(
                &binding.analysis_sha,
                &binding.analysis_contract,
                &binding.body_path,
            )
            .map_err(Status::failed_precondition)?
            .fields
            .into_iter()
            .find(|column| column.name == field)
            .map(|column| crate::analyzer::analysis_fingerprint(column.analysis.as_ref())),
            None => None,
        };
        let held = bound
            .or_else(|| {
                self.bm25.as_ref().and_then(|store| {
                    store
                        .field_index(field)
                        .map(|fi| store.analysis_fingerprint(fi))
                })
            })
            .unwrap_or(0);
        if held != 0 && ((explicit.is_some() && offered == 0) || (offered != 0 && held != offered))
        {
            let reason = if offered == 0 {
                "explicit mapped analysis cannot be omitted"
            } else {
                "the two differ in term identity or corpus sentence language"
            };
            return Err(Status::failed_precondition(format!(
                "field {field:?} was built with analyzer fingerprint {held:#x} but the query's terms were analyzed under {offered:#x}; {reason}"
            )));
        }
        Ok(())
    }
}
