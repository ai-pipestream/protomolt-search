//! Predicates of one query that no document can pass together.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use super::{FilterBound, FilterExpr, E, V};

/// The number a predicate is about: a column, and a key of a map column.
type Subject<'a> = (&'a str, Option<&'a str>);
type Ends<'a> = (Option<&'a FilterBound>, Option<&'a FilterBound>);

/// Whether each predicate leaves a number no value, together with the others
/// on that number: "2023, 2025" asks for a date in both years.
pub(super) fn contradicted<'a>(exprs: impl Iterator<Item = &'a FilterExpr> + Clone) -> Vec<bool> {
    let mut left: BTreeMap<Subject<'a>, Ends<'a>> = BTreeMap::new();
    for (subject, (min, max)) in exprs.clone().flat_map(limits) {
        let ends = left.entry(subject).or_default();
        ends.0 = narrower(ends.0, min, Ordering::Greater);
        ends.1 = narrower(ends.1, max, Ordering::Less);
    }
    exprs
        .map(|expr| {
            limits(expr)
                .iter()
                .any(|(subject, _)| is_empty(left[subject]))
        })
        .collect()
}

/// The ends a predicate sets, each date or number by itself.
fn limits(expr: &FilterExpr) -> Vec<(Subject<'_>, Ends<'_>)> {
    match &expr.expr {
        Some(E::And(list)) => list.exprs.iter().flat_map(limits).collect(),
        Some(E::Number(n)) => vec![((&n.column, None), (n.min.as_ref(), n.max.as_ref()))],
        Some(E::MapNumber(n)) => {
            let subject = (n.column.as_str(), Some(n.key.as_str()));
            vec![(subject, (n.min.as_ref(), n.max.as_ref()))]
        }
        _ => Vec::new(),
    }
}

/// The one of two ends that lets less through. `inward` is how it compares.
fn narrower<'a>(
    a: Option<&'a FilterBound>,
    b: Option<&'a FilterBound>,
    inward: Ordering,
) -> Option<&'a FilterBound> {
    let (Some(first), Some(second)) = (a, b) else {
        return a.or(b);
    };
    let order = compare(first, second);
    let keep_first = order == inward || (order == Ordering::Equal && first.exclusive);
    Some(if keep_first { first } else { second })
}

fn is_empty(ends: Ends<'_>) -> bool {
    let (Some(min), Some(max)) = ends else {
        return false;
    };
    match compare(min, max) {
        Ordering::Less => false,
        Ordering::Equal => min.exclusive || max.exclusive,
        Ordering::Greater => true,
    }
}

/// The predicates on one number all have the type of its column.
fn compare(a: &FilterBound, b: &FilterBound) -> Ordering {
    match (&a.value, &b.value) {
        (Some(V::Num(a)), Some(V::Num(b))) => a.total_cmp(b),
        (Some(V::Int(a)), Some(V::Int(b))) => a.cmp(b),
        (a, b) => unreachable!("limits of two types on one column: {a:?}, {b:?}"),
    }
}
