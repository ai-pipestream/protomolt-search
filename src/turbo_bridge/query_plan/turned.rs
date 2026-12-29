//! Filters that the words beside them turn into something else.
//!
//! The analyzer reads "in Berlin" as a filter wherever it stands, also in
//! "not in Berlin", "in Berlin or Paris" and "between $5000 and $7000". The
//! filter it reads there is wrong: the opposite of what was asked, too narrow,
//! or one that no document can pass. Such a filter is not used, and its words
//! are searched like any others. A filter that is dropped for nothing makes an
//! answer broader; one that is kept wrongly hides what was asked for. So the
//! rules here drop it when in doubt.

use turbo_client::{
    OnePassQueryPlan, QueryComparisonOp as Op, StructuredFilterPayload as P, StructuredFilterPlan,
};
use turbo_query::TimeGrain;

mod lists;

use lists::*;

/// Whether each filter of `plan` is turned by the words beside it. One whose
/// span is no part of the query has no words beside it, and is left for the
/// binder to refuse.
pub(super) fn turned(plan: &OnePassQueryPlan) -> Vec<bool> {
    let gaps = Gaps::new(&plan.query, &plan.filters);
    let filters = &plan.filters;
    let mut turned: Vec<bool> = (0..filters.len())
        .map(|at| {
            let span = filters[at].span;
            let words = plan.query.get(span.start as usize..span.end as usize);
            words.is_some()
                && (gaps.cut_out_of_a_word(at)
                    || gaps.negated(at)
                    || gaps.one_of_several(at)
                    || (!is_name(&filters[at]) && gaps.half_a_range(at, filters[at].comparison))
                    || (has_a_clock(&filters[at]) && gaps.in_a_named_zone(at)))
        })
        .collect();
    // "not in Berlin and Paris", "in Berlin, Paris or Rome": what holds for
    // one item of a list holds for all.
    let listed =
        |at: usize| same_kind(&filters[at], &filters[at + 1]) && is_list_gap(gaps.before(at + 1));
    let pairs = 0..filters.len().saturating_sub(1);
    for at in pairs.clone().chain(pairs.rev()) {
        if listed(at) && (turned[at] || turned[at + 1]) {
            turned[at] = true;
            turned[at + 1] = true;
        }
    }
    turned
}

/// Places and entities are there or not. Other filters are values, which can
/// be the end of a range.
fn is_name(filter: &StructuredFilterPlan) -> bool {
    matches!(
        filter.payload,
        P::Place { .. } | P::Entity { .. } | P::Glossary(_)
    )
}

fn has_a_clock(filter: &StructuredFilterPlan) -> bool {
    matches!(&filter.payload, P::Temporal(t) if t.grain < TimeGrain::Day)
}

fn same_kind(a: &StructuredFilterPlan, b: &StructuredFilterPlan) -> bool {
    std::mem::discriminant(&a.payload) == std::mem::discriminant(&b.payload)
}

/// The words of `text` in lower case. An apostrophe stays in its word.
fn words(text: &str) -> impl DoubleEndedIterator<Item = String> + '_ {
    text.split(|c: char| !(c.is_alphanumeric() || matches!(c, '\'' | '’')))
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
}

fn is(word: Option<&String>, list: &[&str]) -> bool {
    word.is_some_and(|word| list.contains(&word.as_str()))
}

fn are(pair: &[String], list: &[(&str, &str)]) -> bool {
    matches!(pair, [a, b, ..] if list.contains(&(a.as_str(), b.as_str())))
}

fn is_negation(word: &String) -> bool {
    is(Some(word), NEGATIONS) || word.ends_with("n't") || word.ends_with("n’t")
}

/// Whether `clause` has a word that excludes what follows. In "non-smoking"
/// it excludes the rest of its own word.
fn excludes(clause: &str) -> bool {
    let whole_words = clause.split(char::is_whitespace).filter(|word| {
        let joined = word.split_once('-').map(|(_, rest)| rest);
        !joined.is_some_and(|rest| rest.starts_with(char::is_alphanumeric))
    });
    let whole_words: Vec<String> = whole_words.flat_map(words).collect();
    let all_but = |pair: &[String]| is(pair.first(), ALL) && is(pair.last(), BUT);
    whole_words.iter().any(is_negation)
        || (whole_words.windows(2)).any(|pair| are(pair, NEGATING_PAIRS) || all_but(pair))
}

/// Whether the text between two filters makes them items of one list.
fn is_list_gap(gap: &str) -> bool {
    let words: Vec<_> = words(gap).collect();
    match words.as_slice() {
        [] => gap.contains(',') || gap.contains('&'),
        [join] => is(Some(join), JOINS) || is(Some(join), ALTERNATIVES),
        _ => false,
    }
}

/// The text around the filters of a query.
struct Gaps<'a> {
    /// `gaps[i]` stands before filter `i`, and the last one after them all.
    /// `None` where a filter begins inside an earlier one, or where the
    /// analyzer's span is no part of the query.
    gaps: Vec<Option<&'a str>>,
}

impl<'a> Gaps<'a> {
    fn new(query: &'a str, filters: &[StructuredFilterPlan]) -> Self {
        let mut from = 0;
        let mut gaps = Vec::with_capacity(filters.len() + 1);
        for filter in filters {
            gaps.push(query.get(from..filter.span.start as usize));
            from = from.max(filter.span.end as usize);
        }
        gaps.push(query.get(from..));
        Self { gaps }
    }

    fn before(&self, at: usize) -> &'a str {
        self.gaps[at].unwrap_or_default()
    }

    fn after(&self, at: usize) -> &'a str {
        self.before(at + 1)
    }

    /// The last word before the filter that says something, and the ones
    /// behind it.
    fn lead(&self, at: usize) -> Vec<String> {
        let mut words: Vec<String> = words(self.before(at)).collect();
        let last = words.iter().rposition(|word| !is(Some(word), SKIPPED));
        words.split_off(last.unwrap_or(words.len()))
    }

    /// What stands before the filter in its clause, without other filters.
    fn clause_before(&self, at: usize) -> Vec<&'a str> {
        let mut clause = Vec::new();
        for at in (0..=at).rev() {
            let gap = self.before(at);
            let from = clause_start(gap);
            clause.push(&gap[from..]);
            if from > 0 {
                break;
            }
        }
        clause
    }

    /// What stands behind the filter in its clause, without other filters.
    fn clause_after(&self, at: usize) -> Vec<&'a str> {
        let mut clause = Vec::new();
        for at in at..self.gaps.len() - 1 {
            let gap = self.after(at);
            let to = clause_end(gap);
            clause.push(&gap[..to]);
            if to < gap.len() {
                break;
            }
        }
        clause
    }

    /// The filter is a part of something longer: "$5000-$7000",
    /// "2024-03-01..2024-03-05", "15:00:00+02:00", "~$5000", "-Berlin".
    fn cut_out_of_a_word(&self, at: usize) -> bool {
        let (before, after) = (self.gaps[at], self.gaps[at + 1]);
        let head = before.map_or("", |gap| {
            gap.rsplit(char::is_whitespace).next().unwrap_or_default()
        });
        let tail = after.map_or("", |gap| {
            gap.split(char::is_whitespace).next().unwrap_or_default()
        });
        let tail = HARMLESS_ENDINGS
            .iter()
            .find_map(|ending| tail.strip_prefix(ending))
            .unwrap_or(tail);
        let touches_next = at + 2 < self.gaps.len() && after.is_some_and(|gap| gap == tail);
        let ends = |c: char| matches!(c, '.' | ',' | ';' | ':' | '!' | '?' | '…') || closes(c);
        head.contains(|c| !opens(c) && !(at > 0 && matches!(c, ',' | ';' | '&')))
            || tail.contains(|c| !ends(c) && !(touches_next && c == '&'))
            || (touches_next && tail.contains(['.', ':', '…']))
            || self.is_ranged_by_sign(at)
            || (at > 0 && self.is_ranged_by_sign(at - 1))
    }

    /// Only a sign stands between this filter and the next one, and it means a
    /// range or a choice: "$5000 - $7000", "Berlin / Paris".
    fn is_ranged_by_sign(&self, at: usize) -> bool {
        let gap = self.after(at);
        at + 2 < self.gaps.len()
            && words(gap).next().is_none()
            && (gap.contains(['-', '–', '—', '~', '/', '|', '…']) || gap.contains(".."))
    }

    /// A word in the filter's clause excludes it.
    fn negated(&self, at: usize) -> bool {
        let after = self.clause_after(at);
        let next = after.first().and_then(|gap| words(gap).next());
        let lead = self.lead(at);
        self.clause_before(at).into_iter().any(excludes)
            || is(lead.first(), EXCLUDES_NEXT)
            || are(&lead, EXCLUDES_NEXT_PAIRS)
            || is(next.as_ref(), EXCLUDES_LAST)
            || (after.into_iter().flat_map(words)).any(|word| is(Some(&word), EXCLUDES_CLAUSE))
    }

    /// The filter names one of several things of which any will do, or stands
    /// in the second of two alternatives: "cats in Berlin or dogs in Paris".
    fn one_of_several(&self, at: usize) -> bool {
        let begins = |gap: &str| {
            let mut words = words(gap);
            let first = words.next();
            is(first.as_ref(), ALTERNATIVES)
                || (is(first.as_ref(), JOINS) && is(words.next().as_ref(), ALTERNATIVES))
        };
        is(self.lead(at).first(), ALTERNATIVES)
            || begins(self.after(at))
            || (at > 0 && begins(self.before(at)))
    }

    /// The value is one end of a range, or a rough one, and the filter has it
    /// as the exact value.
    fn half_a_range(&self, at: usize, comparison: Op) -> bool {
        let between_filters = |at: usize| {
            let mut words = words(self.before(at));
            at > 0 && is(words.next().as_ref(), RANGE_JOINS) && words.next().is_none()
        };
        between_filters(at)
            || (at + 2 < self.gaps.len() && between_filters(at + 1))
            || self.opened_before(at, comparison)
            || self.opened_after(at)
    }

    /// "10 to 20 kg", "between $5000", "about $5000", "from $5000".
    fn opened_before(&self, at: usize, comparison: Op) -> bool {
        let before: Vec<String> = words(self.before(at)).collect();
        let lead = self.lead(at);
        let from_a_number = match before.as_slice() {
            [.., number, join] => {
                (is(Some(join), RANGE_JOINS) || is(Some(join), JOINS))
                    && number.starts_with(|c: char| c.is_ascii_digit())
            }
            _ => false,
        };
        let rough = is(lead.first(), ROUGHLY) || are(&lead, ROUGHLY_PAIRS);
        let opened = is(lead.first(), OPENS_NEXT) || is(before.last(), OPENS_NEXT);
        from_a_number
            || is(lead.first(), RANGE_STARTS)
            || (rough && comparison == Op::Eq)
            || (opened && matches!(comparison, Op::Eq | Op::Range))
    }

    /// "$5000 max", "$5000 and up", "2024 at the latest", "$5000 give or take".
    fn opened_after(&self, at: usize) -> bool {
        let after: Vec<String> = words(self.after(at)).collect();
        let after: Vec<&str> = after.iter().map(String::as_str).collect();
        match after.as_slice() {
            ["give" | "more", "or", ..] => true,
            ["at", "the", "very", limit, ..] | ["at", "the" | "very", limit, ..]
                if LIMITS.contains(limit) =>
            {
                true
            }
            ["at", limit, ..] => LIMITS.contains(limit),
            [join, open, ..] if JOINS.contains(join) => OPENS_LAST_JOINED.contains(open),
            [open, ..] => OPENS_LAST.contains(open),
            [] => false,
        }
    }

    /// The time is that of a zone the filter leaves out: "3pm EST", "15:00
    /// UTC+2", "15:00 +02:00", "15:00 America/New_York".
    fn in_a_named_zone(&self, at: usize) -> bool {
        let after = self.after(at).trim_start().to_lowercase();
        // The digits may be the next filter.
        let is_offset = |text: &str| {
            (text.trim_start().strip_prefix(['+', '-'])).is_some_and(|rest| {
                rest.is_empty() || rest.starts_with(|c: char| c.is_ascii_digit())
            })
        };
        let from_utc = ["utc", "gmt"]
            .iter()
            .find_map(|utc| after.strip_prefix(utc));
        is(words(&after).next().as_ref(), ZONES)
            || is_offset(from_utc.unwrap_or(&after))
            || (after.split_once('/')).is_some_and(|(area, _)| ZONE_AREAS.contains(&area))
    }
}

fn opens(c: char) -> bool {
    matches!(
        c,
        '(' | '[' | '{' | '<' | '"' | '\'' | '“' | '‘' | '„' | '«' | '¿' | '¡'
    )
}

fn closes(c: char) -> bool {
    matches!(
        c,
        ')' | ']' | '}' | '>' | '"' | '\'' | '”' | '’' | '“' | '»'
    )
}

/// Where the last clause of `gap` begins, 0 if there is no other.
fn clause_start(gap: &str) -> usize {
    let mut from = 0;
    let mut start = 0;
    for (at, end) in clause_breaks(gap) {
        let behind = at + end.len_utf8();
        if !leads_on(&gap[from..at], end) {
            start = behind;
        }
        from = behind;
    }
    start
}

/// Whether `clause` goes on behind its `end`: "excluding the following: ",
/// "except, ". The "of course" in "except, of course, " is only an aside, and
/// "No, " an answer.
fn leads_on(clause: &str, end: char) -> bool {
    let words: Vec<String> = words(clause).collect();
    match (end, words.last()) {
        (':', _) => excludes(clause),
        (',', Some(last)) => {
            (is_negation(last) && last != "no") || words.iter().all(|word| is(Some(word), ASIDES))
        }
        _ => false,
    }
}

/// Where the first clause of `gap` ends, its length if there is no other.
fn clause_end(gap: &str) -> usize {
    clause_breaks(gap).next().map_or(gap.len(), |(at, _)| at)
}

/// The commas and line breaks of `gap`, and punctuation that ends a sentence.
fn clause_breaks(gap: &str) -> impl Iterator<Item = (usize, char)> + '_ {
    gap.char_indices().filter(|&(at, c)| {
        matches!(c, ',' | ';' | ':' | '!' | '?' | '\n')
            || (c == '.' && gap[at + 1..].starts_with(char::is_whitespace))
    })
}
