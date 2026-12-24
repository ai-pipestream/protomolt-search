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

/// Words that exclude what follows them in their clause.
const NEGATIONS: &[&str] = &[
    "not",
    "no",
    "non",
    "never",
    "without",
    "except",
    "excepting",
    "exclude",
    "excludes",
    "excluding",
    "outside",
    "besides",
    "minus",
    "neither",
    "nor",
    "cannot",
    "nicht",
    "kein",
    "keine",
    "keinen",
    "ohne",
    "außer",
    "außerhalb",
    "pas",
    "sans",
    "sauf",
    "hors",
    "sin",
    "excepto",
    "salvo",
    "fuera",
    "niet",
    "geen",
    "zonder",
    "behalve",
    "buiten",
    "senza",
    "tranne",
    "eccetto",
    "não",
    "sem",
    "exceto",
];
/// Words that exclude or compare only what stands right behind them.
const EXCLUDES_NEXT: &[&str] = &["but", "than", "apart", "aside", "instead", "unlike"];
/// Words that exclude what stands right before them.
const EXCLUDES_LAST: &[&str] = &[
    "not",
    "excluded",
    "excepted",
    "aside",
    "ausgenommen",
    "exclus",
];
/// Words between things of which one is enough.
const ALTERNATIVES: &[&str] = &["or", "either", "oder", "entweder", "ou", "o", "oppure"];
/// Words that join two things, or two ends of a range.
const JOINS: &[&str] = &["and", "und", "et", "y", "en", "e"];
/// Words between the ends of a range.
const RANGE_JOINS: &[&str] = &[
    "to", "through", "thru", "until", "till", "bis", "tot", "à", "a",
];
/// Words before the first end of a range.
const RANGE_STARTS: &[&str] = &["between", "zwischen", "entre", "tussen", "tra", "fra"];
/// Words that make a value a rough one.
const ROUGHLY: &[&str] = &[
    "about",
    "around",
    "approximately",
    "approx",
    "roughly",
    "circa",
    "ca",
    "nearly",
    "almost",
    "etwa",
    "ungefähr",
    "environ",
    "aproximadamente",
    "ongeveer",
];
/// Words that open a value to one side, after it.
const OPENS_LAST: &[&str] = &[
    "max", "maximum", "min", "minimum", "plus", "tops", "onward", "onwards", "upward", "upwards",
];
/// The same after "and": "$5000 and up".
const OPENS_LAST_JOINED: &[&str] = &[
    "up", "above", "over", "beyond", "more", "higher", "greater", "later", "after", "newer",
    "onward", "onwards", "upward", "upwards", "down", "below", "under", "less", "lower", "fewer",
    "earlier", "before", "older",
];
/// What may be joined to the end of a filter without changing it.
const HARMLESS_ENDINGS: &[&str] = &["'s", "’s", "-based", "-made", "-born", "-area"];
/// Names of time zones, which the analyzer does not read. A clock in one of
/// them is hours away from the same clock in UTC.
const ZONES: &[&str] = &[
    "et", "est", "edt", "ct", "cst", "cdt", "mt", "mst", "mdt", "pt", "pst", "pdt", "eastern",
    "central", "mountain", "pacific", "bst", "wet", "west", "cet", "cest", "eet", "eest", "msk",
    "ist", "sgt", "hkt", "jst", "kst", "awst", "acst", "aest", "aedt", "nzst", "nzdt",
];
/// Words that say nothing between a filter and the word that turns it.
const SKIPPED: &[&str] = &[
    "the", "a", "an", "of", "in", "at", "on", "from", "for", "to", "with", "any", "der", "die",
    "das", "den", "dem", "von", "im", "le", "la", "les", "de", "en", "el", "los", "las", "het",
];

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
    whole_words.flat_map(words).any(|word| is_negation(&word))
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

    /// A word before the filter, in the same clause and outside of the filters
    /// that took it in, excludes what follows; or one behind it does.
    fn negated(&self, at: usize) -> bool {
        for gap in self.gaps[..=at].iter().rev() {
            let gap = gap.unwrap_or_default();
            let clause = clause_start(gap);
            if excludes(&gap[clause..]) {
                return true;
            }
            if clause > 0 {
                break;
            }
        }
        is(self.word_before(at).as_ref(), EXCLUDES_NEXT)
            || is(words(self.after(at)).next().as_ref(), EXCLUDES_LAST)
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
        is(self.word_before(at).as_ref(), ALTERNATIVES)
            || begins(self.after(at))
            || (at > 0 && begins(self.before(at)))
    }

    /// The value is one end of a range, or a rough one, and the filter has it
    /// as the exact value.
    fn half_a_range(&self, at: usize, comparison: Op) -> bool {
        let before: Vec<_> = words(self.before(at)).collect();
        let word_before = self.word_before(at);
        let mut after = words(self.after(at));
        let (next, second) = (after.next(), after.next());
        let from_a_number = match before.as_slice() {
            [.., number, join] => {
                (is(Some(join), RANGE_JOINS) || is(Some(join), JOINS))
                    && number.starts_with(|c: char| c.is_ascii_digit())
            }
            _ => false,
        };
        let between_filters = |at: usize| {
            let mut words = words(self.before(at));
            at > 0 && is(words.next().as_ref(), RANGE_JOINS) && words.next().is_none()
        };
        from_a_number
            || is(word_before.as_ref(), RANGE_STARTS)
            || (comparison == Op::Eq && is(word_before.as_ref(), ROUGHLY))
            || between_filters(at)
            || (at + 2 < self.gaps.len() && between_filters(at + 1))
            || is(next.as_ref(), OPENS_LAST)
            || (is(next.as_ref(), &["at"]) && is(second.as_ref(), &["least", "most"]))
            || (is(next.as_ref(), JOINS) && is(second.as_ref(), OPENS_LAST_JOINED))
    }

    /// The time is that of a zone the filter leaves out: "3pm EST", "15:00
    /// UTC+2".
    fn in_a_named_zone(&self, at: usize) -> bool {
        let after = self.after(at).trim_start();
        let utc = after.get(..3).is_some_and(|name| {
            name.eq_ignore_ascii_case("utc") || name.eq_ignore_ascii_case("gmt")
        });
        is(words(after).next().as_ref(), ZONES) || (utc && after[3..].starts_with(['+', '-']))
    }

    /// The last word before the filter that says something.
    fn word_before(&self, at: usize) -> Option<String> {
        words(self.before(at)).rfind(|word| !is(Some(word), SKIPPED))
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

/// Where the last clause of `gap` begins: behind a comma, a line break, or
/// punctuation that ends a sentence, 0 if there is none.
fn clause_start(gap: &str) -> usize {
    let ends = |(at, c): (usize, char)| {
        let behind = at + c.len_utf8();
        let ends_clause = matches!(c, ',' | ';' | ':' | '!' | '?' | '\n')
            || (c == '.' && gap[behind..].starts_with(char::is_whitespace));
        ends_clause.then_some(behind)
    };
    gap.char_indices().rev().find_map(ends).unwrap_or(0)
}
