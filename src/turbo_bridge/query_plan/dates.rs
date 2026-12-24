//! The date phrases of a query as predicates.

use turbo_client::{QueryComparisonOp as Op, StructuredFilterPayload as P, StructuredFilterPlan};
use turbo_query::{Origin, TemporalFilter};

use super::{conjunction, number, FilterExpr, NlpColumnSpec, V};
use crate::turbo_bridge::MICROS_PER_SECOND;

/// The interval a date phrase names, on the date column. The analyzer says
/// which ends it has and whether each belongs to it, so the comparison word
/// adds nothing: "before" has no start, "since" no end. `None` for a phrase
/// without an interval ("for 3 days"), for one no instant is in, for a time
/// of day without a day ("3pm", "in the morning"), whose ends count from
/// midnight and name no instant, and for one whose words don't say when.
pub(super) fn date_filter(f: &StructuredFilterPlan, c: &NlpColumnSpec) -> Option<FilterExpr> {
    let P::Temporal(t) = &f.payload else {
        return None;
    };
    let (start, end) = (t.start_epoch_seconds, t.end_epoch_seconds);
    let closed = t.start_inclusive && t.end_inclusive;
    let empty = |(start, end)| start > end || (start == end && !closed);
    let without_a_day = matches!(t.kind.name(), "time" | "timerange");
    let no_instants = without_a_day || start.zip(end).is_some_and(empty);
    if c.date_column.is_empty() || no_instants || unclear_when(t) {
        return None;
    }
    let bound = |op, seconds: i64| {
        let value = V::Int(seconds.saturating_mul(MICROS_PER_SECOND));
        number(&c.date_column, None, op, value)
    };
    let from = if t.start_inclusive { Op::Gte } else { Op::Gt };
    let to = if t.end_inclusive { Op::Lte } else { Op::Lt };
    let ends = [start.map(|s| bound(from, s)), end.map(|e| bound(to, e))];
    conjunction(ends.into_iter().flatten().collect())
}

/// How the analyzer writes the value of "now".
const PRESENT: &str = "PRESENT_REF";

/// Whether a phrase that counts from the moment of the query doesn't say
/// when. "In March" and "Monday" can mean the last one or the next, and the
/// analyzer takes the next. "Now" names one second, and is mostly no date at
/// all ("who is president now").
fn unclear_when(t: &TemporalFilter) -> bool {
    (t.origin == Origin::Relative && t.ambiguous) || t.value_text == PRESENT
}
