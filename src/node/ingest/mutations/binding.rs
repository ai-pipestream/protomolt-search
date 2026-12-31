//! Mapped-schema binding: plan validation and the durable binding record.

use crate::node::*;

/// The record a shard's log holds its binding as.
fn bind_record(binding: &crate::postings::StoredBinding) -> wal_record::Op {
    wal_record::Op::Bind(crate::pb::wal::LoggedBinding {
        plan_fingerprint: binding.plan_fingerprint.clone(),
        body_path: binding.body_path.clone(),
        materialize_sha: binding.materialize_sha.clone(),
        analysis_sha: binding.analysis_sha.clone(),
        analysis_contract: binding.analysis_contract.clone(),
        vector_binding: binding.vector_binding.clone(),
        index_contract: binding.index_contract.clone(),
    })
}

impl ShardState {
    /// The binding a log that starts over this shard as it stands must
    /// hold ([`Self::bind_record_over`]).
    pub(in crate::node) fn catalog_bind_record(&self) -> Option<wal_record::Op> {
        Self::bind_record_over(self.mapped_binding.as_ref(), physical_rows(self))
    }

    /// The binding a log that starts over `rows` rows must hold. The log of a
    /// shard without rows counts as its whole history: a split or a replica
    /// that replays it must find the binding ahead of the rows. A log that
    /// starts over rows records that it lacks them, and no replay starts from
    /// it.
    pub(in crate::node) fn bind_record_over(
        binding: Option<&crate::postings::StoredBinding>,
        rows: u64,
    ) -> Option<wal_record::Op> {
        binding.filter(|_| rows == 0).map(bind_record)
    }
}

impl NodeServiceImpl {
    /// Validate one mapped bind against this shard: derive the plan
    /// (derivation is deterministic, so both sides compute it
    /// independently), hold it to the client's expected fingerprint,
    /// and refuse — up front, naming every gap at once — landing
    /// columns this shard does not declare. Nothing streams until the
    /// bind stands.
    pub(in crate::node) fn bind_mapped(
        &self,
        bind: &crate::pb::MappedBind,
    ) -> Result<
        (
            crate::mapping::Extractor,
            crate::mapped_analysis::MappedAnalysis,
        ),
        Status,
    > {
        if bind.expected_fingerprint.is_empty() {
            return Err(Status::invalid_argument(
                "expected_fingerprint is required: dry-run the plan with PlanIndex first, \
                 review it, and bind the fingerprint you saw",
            ));
        }
        let mut extractor = crate::mapping::Extractor::with_definition(
            &bind.descriptor_set,
            &bind.message_type,
            &bind.body_path,
            bind.index_definition.as_ref(),
        )?;
        let vector = crate::mapped_vector::bind(
            extractor
                .plan()
                .vector_binding
                .as_ref()
                .expect("derived vector binding"),
            bind.vector_embedding.as_ref(),
        )?;
        extractor.bind_vector(vector.clone());
        let analysis = crate::mapped_analysis::MappedAnalysis::resolve(bind, &extractor)?;
        if self
            .config
            .analysis_addr
            .as_deref()
            .map(crate::analyzer::AnalysisBackend::parse)
            .transpose()?
            == Some(crate::analyzer::AnalysisBackend::Native)
        {
            analysis.validate_native()?;
        }
        let plan = extractor.plan();
        if plan.fingerprint != bind.expected_fingerprint {
            return Err(Status::failed_precondition(format!(
                "plan fingerprint mismatch: this node derives {} but the bind expects {}; \
                 the descriptor set or the derivation rules changed since the plan was \
                 reviewed — re-run PlanIndex and review the difference",
                plan.fingerprint, bind.expected_fingerprint
            )));
        }
        self.validate_mapped_columns(&extractor)?;
        if let Some(spec) = &bind.materialize {
            self.compiled_materialize(spec)?;
        }
        // The first bind pins the shard to this plan identity (recorded to
        // the WAL now, to the store's binding entry at flush); every later
        // bind must match it exactly.
        let incoming = crate::postings::StoredBinding {
            plan_fingerprint: plan.fingerprint.clone(),
            index_contract: crate::index_contract::from_plan(plan)?,
            body_path: extractor.body_path().to_string(),
            materialize_sha: materialize_sha(bind.materialize.as_ref()),
            analysis_sha: analysis.digest.clone(),
            analysis_contract: analysis.contract.clone(),
            vector_binding: prost::Message::encode_to_vec(&vector),
        };
        let mut guard = self.write_in_stream()?;
        self.check_takes_writes(&guard)?;
        self.validate_vector_column_name(&vector.field, guard.bm25.as_ref())?;
        self.check_store_dimension(&guard, &vector)?;
        Self::verify_or_record_mapped_binding(&mut guard, incoming)?;
        Ok((extractor, analysis))
    }

    /// The dimension this node stores for a model of `dims` dimensions: the
    /// Matryoshka active prefix when one is configured and fits, else `dims`.
    fn stored_dimension(&self, dims: u32) -> usize {
        self.config
            .matryoshka_active_dim
            .filter(|&active| active <= dims)
            .unwrap_or(dims) as usize
    }

    /// Refuse a binding whose embedding the shard's existing vector stores
    /// cannot hold, before the binding is recorded.
    pub(in crate::node) fn check_store_dimension(
        &self,
        guard: &ShardState,
        vector: &crate::pb::MappedVectorBinding,
    ) -> Result<(), Status> {
        if guard.mapped_binding.is_some() {
            // An existing binding is compared whole; its stores were checked.
            return Ok(());
        }
        let stored = self.stored_dimension(vector.declared_dimensions);
        match guard.vector_store_dims().find(|&dim| dim != stored) {
            None => Ok(()),
            Some(dim) => Err(Status::failed_precondition(format!(
                "the shard's vector store has {dim} dimensions, but the embedding the shard \
                 holds is {} dimensions stored at {stored}",
                vector.declared_dimensions
            ))),
        }
    }

    /// The width the bound (or, unbound, the stated) embedding is stored at.
    fn bound_store_width(
        &self,
        guard: &ShardState,
    ) -> Result<Option<(crate::pb::MappedVectorBinding, usize)>, Status> {
        // An unbound shard holds its vectors to the embedding the node
        // states, as a binding would.
        let stated = || {
            guard
                .vector_embedding
                .as_ref()
                .map(|embedding| crate::pb::MappedVectorBinding {
                    field: guard.vector_field.clone(),
                    declared_dimensions: embedding.dims,
                    embedding: Some(embedding.clone()),
                    ..Default::default()
                })
        };
        Ok(guard.stored_vector_binding()?.or_else(stated).map(|bound| {
            let stored = self.stored_dimension(bound.declared_dimensions);
            (bound, stored)
        }))
    }

    /// Refuse a vector store of `dim` dimensions on a shard whose
    /// embedding is stored at another width.
    pub(in crate::node) fn check_bound_store_width(
        &self,
        guard: &ShardState,
        dim: usize,
    ) -> Result<(), Status> {
        match self.bound_store_width(guard)? {
            Some((bound, stored)) if stored != dim => Err(Status::failed_precondition(format!(
                "a vector store of {dim} dimensions cannot hold the embedding the shard \
                 holds: its {} dimensions are stored at {stored}",
                bound.declared_dimensions
            ))),
            _ => Ok(()),
        }
    }

    /// Hold vectors written outside a mapped stream to the embedding the
    /// shard holds. A batch is either the embedding's own width, checked
    /// like a mapped vector, or the narrower width this node stores it at:
    /// the node's own replicated Matryoshka prefixes, which carry no length
    /// to check.
    pub(in crate::node) fn check_unmapped_vectors(
        &self,
        guard: &ShardState,
        batch: &crate::pb::AddVectorsRequest,
    ) -> Result<(), Status> {
        let Some((bound, stored)) = self.bound_store_width(guard)? else {
            return Ok(());
        };
        let full = bound.declared_dimensions as usize;
        let dim = match batch.dim {
            0 => stored,
            dim => dim as usize,
        };
        if dim != full && dim != stored {
            return Err(Status::invalid_argument(format!(
                "batch dim {dim} is not the {full} dimensions of the embedding the shard holds"
            )));
        }
        if dim == full {
            for vector in batch.vectors.chunks_exact(full) {
                crate::mapped_vector::check_vector(&bound, vector)
                    .map_err(Status::invalid_argument)?;
            }
        }
        Ok(())
    }

    fn validate_mapped_columns(&self, extractor: &crate::mapping::Extractor) -> Result<(), Status> {
        let mut missing: Vec<String> = Vec::new();
        for field in &extractor.plan().fields {
            use crate::pb::ColumnFamily;
            let name = &field.name;
            let (table, flag) = if field.family == ColumnFamily::TextField as i32 {
                if field.path == extractor.body_path() {
                    continue;
                }
                if name == "body" {
                    return Err(Status::invalid_argument(format!(
                        "mapped text field {} lands as \"body\" but is not the bound body; \
                         rename it with a hint, or bind it as body_path",
                        field.path
                    )));
                }
                (&self.config.bm25_fields, "--bm25-fields")
            } else if field.family == ColumnFamily::Facet as i32 {
                (&self.config.facet_fields, "--facet-fields")
            } else if field.family == ColumnFamily::I64 as i32 {
                (&self.config.integer_fields, "--integer-fields")
            } else if field.family == ColumnFamily::U64 as i32 {
                (
                    &self.config.unsigned_integer_fields,
                    "--unsigned-integer-fields",
                )
            } else if field.family == ColumnFamily::F64 as i32 {
                (&self.config.numeric_fields, "--numeric-fields")
            } else if field.family == ColumnFamily::MapFacet as i32 {
                (&self.config.map_facet_fields, "--map-facet-fields")
            } else if field.family == ColumnFamily::MapF64 as i32 {
                (&self.config.map_numeric_fields, "--map-numeric-fields")
            } else if field.family == ColumnFamily::MapI64 as i32 {
                (&self.config.map_integer_fields, "--map-integer-fields")
            } else if field.family == ColumnFamily::MapU64 as i32 {
                (
                    &self.config.map_unsigned_integer_fields,
                    "--map-unsigned-integer-fields",
                )
            } else {
                continue;
            };
            if self
                .config
                .derived
                .as_deref()
                .is_some_and(|declaration| declaration.is_derived(name))
            {
                return Err(Status::invalid_argument(format!(
                    "mapped field {} lands as {name:?}, a derived column this index computes \
                     from its declaration; rename the mapping with a hint",
                    field.path
                )));
            }
            if !table.iter().any(|declared| declared == name) {
                missing.push(format!("{name:?} ({flag})"));
            }
        }
        if !missing.is_empty() {
            return Err(Status::failed_precondition(format!(
                "the plan lands columns this shard does not declare: {}; declare them and \
                 restart the node, or revise the plan",
                missing.join(", ")
            )));
        }
        Ok(())
    }

    fn verify_or_record_mapped_binding(
        guard: &mut ShardState,
        incoming: crate::postings::StoredBinding,
    ) -> Result<(), Status> {
        match &guard.mapped_binding {
            Some(bound) if *bound != incoming => {
                let mut differs = Vec::new();
                if bound.plan_fingerprint != incoming.plan_fingerprint {
                    differs.push(format!(
                        "the plan (bound {}, offered {})",
                        bound.plan_fingerprint, incoming.plan_fingerprint
                    ));
                }
                if bound.body_path != incoming.body_path {
                    differs.push(format!(
                        "the body (bound {:?}, offered {:?})",
                        bound.body_path, incoming.body_path
                    ));
                }
                if bound.analysis_sha != incoming.analysis_sha {
                    differs.push("the field analysis specs".to_string());
                }
                if bound.vector_binding != incoming.vector_binding {
                    differs.push("the vector field binding or its embedding".to_string());
                }
                if bound.index_contract != incoming.index_contract {
                    differs.push("the explicit index policy".to_string());
                }
                if bound.materialize_sha != incoming.materialize_sha {
                    differs.push("the materialize spec".to_string());
                }
                Err(Status::failed_precondition(format!(
                    "this shard is durably bound to another mapping; {} differ{}. An index \
                     only ever pairs with the plan it was written under — rebuild from \
                     original documents to change the mapping",
                    differs.join(" and "),
                    if differs.len() == 1 { "s" } else { "" }
                )))
            }
            Some(_) => Ok(()),
            None => Self::record_initial_binding(
                guard,
                incoming,
                "cannot bind a mapping to a populated unbound shard; rebuild from original documents",
            ),
        }
    }

    fn record_initial_binding(
        guard: &mut ShardState,
        incoming: crate::postings::StoredBinding,
        populated_err: &'static str,
    ) -> Result<(), Status> {
        let vector =
            crate::mapped_vector::decode(&incoming.vector_binding, &incoming.plan_fingerprint)?;
        if let Some(vector) = &vector {
            guard.check_bound_vector(vector)?;
        }
        if physical_rows(guard) != 0 {
            return Err(Status::failed_precondition(populated_err));
        }
        let staged = stage(&mut guard.wal, [bind_record(&incoming)])?;
        guard.mapped_binding = Some(incoming);
        settle(&mut guard.wal, staged, true);
        guard.advance_stats_epoch();
        Ok(())
    }

    /// Put the binding a shard without rows took from its catalog on disk
    /// in its log. The shard serves only with the record there: nothing
    /// would write it later, and whatever reads the log finds it unbound
    /// until then. A record the log held when it was opened (`logged`) is
    /// synced again, because the process that wrote it may have ended
    /// before its own sync. After a failure the shard has no log, and the
    /// open refuses.
    pub(in crate::node) fn settle_catalog_binding(&self, logged: bool) -> Result<(), String> {
        let mut guard = write_shard(&self.state);
        let Some(bind) = guard.catalog_bind_record() else {
            return Ok(());
        };
        let Some(mut wal) = guard.wal.take() else {
            return Ok(());
        };
        let dir = wal.dir().to_path_buf();
        let synced = if logged {
            wal.flush().map(|()| wal)
        } else {
            wal.append_marker_synced(bind)
        };
        let mut wal = synced.map_err(|e| {
            format!(
                "put the catalog's mapped binding on disk in {}: {e}",
                dir.display()
            )
        })?;
        wal.flush_marker_in_force(0);
        guard.wal = Some(wal);
        Ok(())
    }

    /// Establish or verify the mapped-plan binding on a state the caller
    /// holds: `Ok(true)` when it was already bound to exactly `incoming`,
    /// `Ok(false)` when this call bound it (logging the Bind record); a
    /// different binding, or a populated unbound shard, refuse by name.
    pub(crate) fn apply_binding_locked(
        guard: &mut ShardState,
        incoming: crate::postings::StoredBinding,
    ) -> Result<bool, Status> {
        guard.check_index_owned_write()?;
        guard.check_rows_are_back()?;
        crate::mapped_analysis::decode_contract(
            &incoming.analysis_sha,
            &incoming.analysis_contract,
            &incoming.body_path,
        )
        .map_err(Status::invalid_argument)?;
        crate::mapped_vector::decode(&incoming.vector_binding, &incoming.plan_fingerprint)?;
        crate::index_contract::validate_binding(
            &incoming.index_contract,
            &incoming.plan_fingerprint,
            &incoming.vector_binding,
        )?;
        match guard.mapped_binding.as_ref() {
            Some(bound) if *bound != incoming => Err(Status::failed_precondition(format!(
                "replica is bound to plan {} body {:?}, source WAL requires plan {} body {:?}",
                bound.plan_fingerprint,
                bound.body_path,
                incoming.plan_fingerprint,
                incoming.body_path
            ))),
            Some(_) => Ok(true),
            None => {
                Self::record_initial_binding(
                    guard,
                    incoming,
                    "cannot apply a WAL mapping binding to a populated unbound shard; install the matching base snapshot",
                )?;
                Ok(false)
            }
        }
    }
}
