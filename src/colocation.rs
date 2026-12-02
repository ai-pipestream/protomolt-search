//! Whether a row carries the proof that its lineage parent's rows share its
//! shard, and whether every shard of a fan-out answered that its rows do.

use crate::pb::AddDocumentsRequest;

/// A row carries the colocation proof when it names no lineage parent at
/// all, or when it arrived with a stable routing key. The key is proof
/// under routed ingest's convention, which nothing here checks: every
/// chunk of a source document is sent under that document's key, and the
/// key reaches one shard for as long as the rows live. A lineage parent id
/// lives in the source document's id space, not this shard's positional
/// one, so a parent id that happens to equal the row's global id proves
/// nothing. A row with a lineage parent and no key proves nothing.
pub(crate) fn row_proves_parent_colocated(doc: &AddDocumentsRequest, keyed: bool) -> bool {
    keyed || doc.lineage.is_none()
}

/// Whether every shard one fan-out consulted answered that its rows carry
/// the colocation proof: the fold a coordinator or relay runs over its
/// shards' `parents_colocated` answers. A consulted shard stays unproven
/// until its own terminal answer says otherwise, so an answer that never
/// sets the field or is never folded in reads as no proof. A shard the
/// placement mask skips is left out: it serves no row, and the fold says
/// nothing about the rows it holds.
#[derive(Debug)]
pub(crate) struct FleetColocation {
    unproven: Vec<bool>,
}

impl FleetColocation {
    /// The fold over `shards` shards, minus the ones `skipped` marks.
    pub(crate) fn new(shards: usize, skipped: Option<&[bool]>) -> Self {
        Self {
            unproven: (0..shards)
                .map(|shard| !skipped.is_some_and(|mask| mask[shard]))
                .collect(),
        }
    }

    /// The terminal answer of consulted shard `shard`.
    pub(crate) fn answer(&mut self, shard: usize, parents_colocated: bool) {
        self.unproven[shard] = !parents_colocated;
    }

    /// True only once every consulted shard has answered that it proves
    /// colocation.
    pub(crate) fn proven(&self) -> bool {
        !self.unproven.contains(&true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::DocLineage;

    fn with_parent(parent_id: Option<u64>) -> AddDocumentsRequest {
        AddDocumentsRequest {
            lineage: parent_id.map(|parent_id| DocLineage {
                parent_id,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn unparented_and_keyed_rows_prove_colocation_and_unkeyed_children_do_not() {
        assert!(row_proves_parent_colocated(&with_parent(None), false));
        assert!(!row_proves_parent_colocated(&with_parent(Some(7)), false));
        assert!(!row_proves_parent_colocated(&with_parent(Some(3)), false));
        assert!(row_proves_parent_colocated(&with_parent(Some(3)), true));
    }

    #[test]
    fn a_fleet_proves_colocation_only_when_every_consulted_shard_answers_that_it_does() {
        let mut fleet = FleetColocation::new(3, None);
        assert!(!fleet.proven(), "no shard has answered");
        fleet.answer(0, true);
        fleet.answer(2, true);
        assert!(!fleet.proven(), "shard 1 never answered");
        fleet.answer(1, false);
        assert!(!fleet.proven(), "shard 1 proves nothing");
        fleet.answer(1, true);
        assert!(fleet.proven());
        fleet.answer(0, false);
        assert!(!fleet.proven(), "one unproven shard is enough");
    }

    #[test]
    fn a_skipped_shard_is_left_out_and_a_consulted_one_must_answer() {
        let mut fleet = FleetColocation::new(3, Some(&[false, true, false]));
        fleet.answer(0, true);
        assert!(!fleet.proven(), "shard 2 was consulted and is silent");
        fleet.answer(2, true);
        assert!(fleet.proven(), "the skipped shard served no row");
    }
}
