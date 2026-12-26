//! The field a lexical leg reads on this shard, and the phrase window its
//! documents must hold.

use crate::filter::PhraseGate;
use crate::node::*;

/// The name of the field a leg names; an empty name is the body.
pub(in crate::node) fn leg_field_name(field: &str) -> &str {
    match field {
        "" => "body",
        field => field,
    }
}

/// The store's index of the field a leg names.
pub(in crate::node) fn leg_field_index(store: &Bm25Shard, field: &str) -> Result<usize, Status> {
    if field.is_empty() {
        return Ok(0);
    }
    store.field_index(field).ok_or_else(|| {
        Status::failed_precondition(format!(
            "lexical field {field:?} is absent from this shard; a phrase cannot be served on \
             part of the fleet"
        ))
    })
}

/// The gate of a leg's phrase over `index`, its field on this shard.
pub(in crate::node) fn leg_phrase_gate<'a>(
    index: &'a dyn Bm25Index,
    field: &str,
    terms: &'a [String],
    phrase: &crate::pb::PhraseLeg,
) -> Result<PhraseGate<'a>, Status> {
    if !index.has_positions() {
        return Err(Status::failed_precondition(format!(
            "field {:?} has no token positions on this shard; a phrase or slop query needs \
             --position-fields and a rebuilt generation",
            leg_field_name(field)
        )));
    }
    PhraseGate::new(index, terms, phrase).map_err(Status::invalid_argument)
}
