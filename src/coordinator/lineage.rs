//! Lineage retrieval under document and field permissions.

use super::*;

/// Why a lineage read gave no answer, and the shard that failed it after the
/// time it was given, when it was one shard's failure.
pub(super) struct LineageFailure {
    #[cfg(feature = "net")]
    pub(super) shard: Option<(usize, Duration)>,
    pub(super) error: Status,
}

impl LineageFailure {
    fn of_shard(shard: usize, elapsed: Duration, error: Status) -> Self {
        #[cfg(not(feature = "net"))]
        let _ = (shard, elapsed);
        Self {
            #[cfg(feature = "net")]
            shard: Some((shard, elapsed)),
            error,
        }
    }
}

impl From<Status> for LineageFailure {
    fn from(error: Status) -> Self {
        Self {
            #[cfg(feature = "net")]
            shard: None,
            error,
        }
    }
}

impl CoordinatorServiceImpl {
    /// The lineage keys of every requested document across the shards:
    /// doc id to (parent_id, group_id). A document without lineage
    /// parents itself in the high-bit-tagged domain and has group 0. A
    /// deleted or unknown id is absent.
    pub async fn lineage_keys(&self, ids: &[u64]) -> Result<HashMap<u64, (u64, u64)>, Status> {
        self.read_lineage(ids, &crate::lineage::LineageSelection::new(&[])?, None)
            .await
    }

    /// Read exactly one lineage column, including its field-disclosure check.
    pub async fn lineage_key(
        &self,
        ids: &[u64],
        column: &str,
    ) -> Result<HashMap<u64, u64>, Status> {
        let field = match column {
            "parent_id" => crate::pb::LineageField::ParentId,
            "group_id" => crate::pb::LineageField::GroupId,
            _ => return Err(Status::invalid_argument("unknown lineage column")),
        };
        let selection = crate::lineage::LineageSelection::new(&[field as i32])?;
        Ok(self
            .read_lineage(ids, &selection, None)
            .await?
            .into_iter()
            .map(|(id, (parent, group))| {
                (
                    id,
                    if field == crate::pb::LineageField::ParentId {
                        parent
                    } else {
                        group
                    },
                )
            })
            .collect())
    }

    pub(super) async fn read_lineage(
        &self,
        ids: &[u64],
        selection: &crate::lineage::LineageSelection,
        by_shard: Option<&HashMap<usize, Vec<u64>>>,
    ) -> Result<HashMap<u64, (u64, u64)>, Status> {
        let read = self.read_lineage_of(ids, selection, by_shard).await;
        read.map_err(|failure| failure.error)
    }

    /// [`Self::read_lineage`], naming the shard that failed it.
    pub(super) async fn read_lineage_of(
        &self,
        ids: &[u64],
        selection: &crate::lineage::LineageSelection,
        by_shard: Option<&HashMap<usize, Vec<u64>>>,
    ) -> Result<HashMap<u64, (u64, u64)>, LineageFailure> {
        if let Some(fields) = &self.field_permissions {
            for column in selection.columns() {
                fields.dictionary(column)?;
            }
        }
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut known = vec![false; scope.column_count()];
        // A row kept from a shard that stopped answering has lineage only
        // that shard knows; without it the row would leave its group.
        self.refuse_kept_rows(ids, "lineage")?;
        let deadline = self.fanout_deadline();
        let mut tasks = Vec::with_capacity(self.node_addrs.len());
        for (shard, node) in self.node_addrs.iter().enumerate() {
            let requested = match by_shard {
                None => ids,
                Some(owners) => owners.get(&shard).map_or(&[][..], Vec::as_slice),
            };
            if by_shard.is_some() && requested.is_empty() && self.document_visibility.is_none() {
                continue;
            }
            // Every row left is on a shard the request still asks, unless
            // the caller named this shard as an owner.
            if self.shard_lost(shard) && (by_shard.is_none() || requested.is_empty()) {
                continue;
            }
            let claim = self
                .query_read_versions
                .as_ref()
                .map(|claims| claims[shard])
                .unwrap_or_default();
            let request = crate::pb::ResolveParentsRequest {
                doc_ids: requested.to_vec(),
                fields: selection.wire(),
                visibility: self.document_visibility.clone(),
                expected_stats_epoch: claim.epoch,
                expected_stats_incarnation: claim.incarnation(),
                left_out: self.left_out(shard),
                as_of: self.pinned_rows(shard),
            };
            let mut client = self.node_client(node)?;
            let requested: std::collections::HashSet<u64> = requested.iter().copied().collect();
            let asked = self.shard_call(shard, self.deadline_of(shard, deadline));
            tasks.push((
                shard,
                requested,
                tokio::spawn(async move {
                    let started = std::time::Instant::now();
                    let call = client.resolve_parents(request);
                    let answer = asked.answer("lineage read", call).await;
                    (started.elapsed(), answer)
                }),
            ));
        }
        let mut out = HashMap::with_capacity(ids.len());
        for (shard, requested, task) in tasks {
            let (elapsed, answer) = task
                .await
                .map_err(|e| Status::internal(format!("lineage task failed: {e}")))?;
            let answer = self.wanted_answer(shard, answer, &mut None);
            let answer = answer.map_err(|error| LineageFailure::of_shard(shard, elapsed, error))?;
            let Some(response) = answer else {
                continue;
            };
            self.check_read_view(shard, &scope, &response, &mut known)?;
            selection.validate_echo(&response.fields)?;
            take_rows(response.parents, selection, &requested, &mut out)?;
        }
        self.check_visibility_columns(&known)?;
        Ok(out)
    }
}

/// Add one shard's rows to `out`: each asked of that shard, and none
/// another shard already answered for.
fn take_rows(
    rows: Vec<crate::pb::ResolvedParent>,
    selection: &crate::lineage::LineageSelection,
    requested: &std::collections::HashSet<u64>,
    out: &mut HashMap<u64, (u64, u64)>,
) -> Result<(), Status> {
    for resolved in rows {
        selection.validate_row(&resolved)?;
        if !requested.contains(&resolved.doc_id) {
            return Err(Status::failed_precondition(
                "lineage response returned an unrequested row",
            ));
        }
        if out
            .insert(resolved.doc_id, (resolved.parent_id, resolved.group_id))
            .is_some()
        {
            return Err(Status::failed_precondition(
                "lineage response returned duplicate row ownership",
            ));
        }
    }
    Ok(())
}
