//! BM25 query execution, dictionary prefix scans, and hybrid leg fusion.

mod bm25;
mod hybrid;
mod leg_field;
mod raw_legs;

pub(in crate::node) use self::bm25::{
    bm25_scoring_fingerprint, cut_snippets, explain_terms, highlight_plan, params_from,
};
pub(in crate::node) use self::hybrid::{LegCompute, LegFilters, LegResults, VectorLegControls};
pub(in crate::node) use self::leg_field::{leg_field_index, leg_field_name, leg_phrase_gate};
