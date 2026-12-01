//! Spliced-rustdoc detector for `code_hygiene`.
//!
//! An item inserted between a `///` block and the declaration it describes
//! leaves that text on the inserted item and its real owner undocumented.
//! Three rules flag the forms this takes, over every item of every file:
//!
//! - **fused**: a doc paragraph has a seam, a line that starts a new sentence
//!   although the line above had room for its first word, and either the
//!   text above the seam names an undocumented item declared just below, or
//!   the seam is in the first paragraph, whose first sentence does not name
//!   the item while the sentence starting at the seam does.
//! - **stolen**: a doc block names the undocumented item on the very next line
//!   after its own item, and does not name its own item.
//! - **detached**: a blank line sits between a doc block and its item.
//!
//! "Names" compares identifier words (`snake_case` and `CamelCase` humps of
//! three letters or more) with the words of the doc text: two words match
//! when one starts the other or they share five leading letters.
//!
//! The scan keeps no list of items or expected phrases and reads one tree,
//! not a diff, so it sees a block on the wrong item only when the text and
//! layout give it away. It does not see:
//!
//! - an inserted item separated from the owner by a blank line, a comment,
//!   an `impl`, a `use` or a macro call, unless its own doc was fused in;
//! - two or more inserted items, or an owner further than
//!   [`ORPHAN_WINDOW`] items below;
//! - a doc whose words do not appear in its owner's name, or do appear in
//!   the inserted item's name;
//! - a fused block whose upper comment ends on a line too full to take the
//!   next word, or whose two halves sit on one line or in separate
//!   paragraphs;
//! - docs on fields and variants, `/** */` blocks and `#[doc]` attributes.
//!
//! It also flags two legitimate shapes, each cleared by the remedy in its
//! message:
//!
//! - a documented item directly above an undocumented one that its doc
//!   mentions without using a word of its own name (a group of constants
//!   under one comment, `fn new` above a helper);
//! - a first paragraph whose opening sentence avoids the item's name while a
//!   later sentence, starting at a seam, uses it.

use std::ops::Range;

use crate::rustdoc::{items, DocLine, Item};

/// How many following items of the same scope may own the stray text of a
/// fused block.
const ORPHAN_WINDOW: usize = 4;
/// Two words that share this many leading letters match even when neither
/// starts the other (`publish` and `publication`).
const SHARED_PREFIX: usize = 5;
/// Identifier words too common to tie a doc block to an item.
const STOP_WORDS: &[&str] = &[
    "all", "and", "any", "for", "from", "get", "has", "impl", "into", "its", "new", "not", "one",
    "set", "the", "with",
];
const CLOSERS: [char; 5] = [')', '`', ']', '"', '\''];
const OPENERS: [char; 5] = ['(', '`', '[', '"', '\''];

pub(crate) fn find_splices(rel: &str, src: &str) -> Vec<String> {
    let items = items(src);
    let mut out = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        if item.doc.is_empty() {
            continue;
        }
        let later: Vec<&Item<'_>> = items[idx + 1..]
            .iter()
            .filter(|next| next.scope == item.scope)
            .take(ORPHAN_WINDOW)
            .collect();
        let name = item.name;
        if let Some(line) = item.gap_line {
            out.push(format!(
                "{rel}:{line}: blank line between a rustdoc block and `{name}`; the block still \
                 documents `{name}`, so delete the line or move the block to its item"
            ));
        }
        if let Some((line, why)) = fused(item, &later) {
            out.push(format!(
                "{rel}:{line}: rustdoc on `{name}` reads as two comments fused at this line: {why}"
            ));
        }
        if let Some(owner) = stolen(item, later.first().copied()) {
            out.push(format!(
                "{rel}:{}: rustdoc on `{name}` names `{owner}`, the undocumented item on the \
                 next line, and not `{name}`; move the block to `{owner}` or give each item \
                 its own",
                item.line
            ));
        }
    }
    out
}

/// The first seam of `item`'s doc block that carries evidence of a second
/// subject, with that evidence and its remedy.
fn fused(item: &Item<'_>, later: &[&Item<'_>]) -> Option<(usize, String)> {
    let doc = &item.doc;
    let name = item.name;
    let own = name_words(name);
    let summary_end = doc.iter().position(|line| line.text.trim().is_empty());
    seams(doc).into_iter().find_map(|seam| {
        let above = joined(&doc[..seam]);
        let own_in_summary = cover(&words(first_sentence(&above)), &own);
        let above_words = words(&above);
        let orphan = later.iter().find(|next| {
            let named = cover(&above_words, &name_words(next.name));
            next.doc.is_empty() && named.at_least_half() && named.exceeds(own_in_summary)
        });
        if let Some(orphan) = orphan {
            let owner = orphan.name;
            let otherwise = if own.is_empty() {
                format!("give `{owner}` its own doc")
            } else {
                "say so in its first sentence".to_string()
            };
            return Some((
                doc[seam].line,
                format!(
                    "the text above names `{owner}`, undocumented below; move it to `{owner}`, \
                     or if the whole block describes `{name}`, {otherwise}"
                ),
            ));
        }
        let below = joined(&doc[seam..]);
        let shifts = summary_end.is_none_or(|end| seam < end)
            && own_in_summary.hits == 0
            && cover(&words(first_sentence(&below)), &own).hits > 0;
        shifts.then(|| {
            let why = format!(
                "the first sentence does not name `{name}`, the sentence starting here does; \
                 move the stray text to the item it describes, or if this is one comment, \
                 open it with what `{name}` is"
            );
            (doc[seam].line, why)
        })
    })
}

/// The undocumented item on the line after `item` that `item`'s doc block
/// names instead of `item`.
fn stolen<'a>(item: &Item<'_>, next: Option<&Item<'a>>) -> Option<&'a str> {
    let next = next.filter(|next| next.doc.is_empty() && next.abuts(item))?;
    let text = words(&joined(&item.doc));
    let own = cover(&text, &name_words(item.name));
    let named = cover(&text, &name_words(next.name));
    (own.hits == 0 && named.at_least_half()).then_some(next.name)
}

fn joined(doc: &[DocLine<'_>]) -> String {
    let lines: Vec<&str> = doc.iter().map(|line| line.text).collect();
    lines.join(" ")
}

/// Doc line indices where a new sentence starts although its first word fit
/// on the line above, within one prose paragraph.
pub(crate) fn seams(doc: &[DocLine<'_>]) -> Vec<usize> {
    let mut out = Vec::new();
    for paragraph in prose_paragraphs(doc) {
        let width = |i: usize| doc[i].text.trim_end().chars().count();
        let widest = paragraph.clone().map(width).max().unwrap_or(0);
        for i in paragraph.start + 1..paragraph.end {
            let above = doc[i - 1].text.trim_end();
            let below = doc[i].text.trim_start();
            let first_word = below.split_whitespace().next().unwrap_or("");
            let ends = above.trim_end_matches(CLOSERS).ends_with(['.', '!', '?']);
            let starts = below
                .trim_start_matches(OPENERS)
                .starts_with(char::is_uppercase);
            if ends && starts && width(i - 1) + 1 + first_word.chars().count() <= widest {
                out.push(i);
            }
        }
    }
    out
}

/// Runs of consecutive prose lines: no blank lines, code fences, list items,
/// quotes or indented continuations.
fn prose_paragraphs(doc: &[DocLine<'_>]) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let mut start = None;
    let mut fenced = false;
    for (i, line) in doc.iter().enumerate() {
        let fence = line.text.trim_start().starts_with("```");
        let prose = !fenced && !fence && is_prose(line.text);
        if fence {
            fenced = !fenced;
        }
        match (prose, start) {
            (true, None) => start = Some(i),
            (false, Some(first)) => {
                out.push(first..i);
                start = None;
            }
            _ => {}
        }
    }
    if let Some(first) = start {
        out.push(first..doc.len());
    }
    out
}

fn is_prose(text: &str) -> bool {
    let Some(first) = text.split_whitespace().next() else {
        return false;
    };
    let numbered = first
        .strip_suffix(['.', ')'])
        .is_some_and(|digits| !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()));
    let marker = matches!(first, "-" | "*" | "+" | ">");
    !text.starts_with(' ') && !numbered && !marker
}

/// `text` up to and including its first sentence terminator.
pub(crate) fn first_sentence(text: &str) -> &str {
    for (i, ch) in text.char_indices() {
        if !matches!(ch, '.' | '!' | '?') {
            continue;
        }
        let rest = text[i + 1..].trim_start_matches(CLOSERS);
        if rest.is_empty() || rest.starts_with(char::is_whitespace) {
            return &text[..=i];
        }
    }
    text
}

/// Lowercased ASCII words of three letters or more, split at every
/// non-letter and at `CamelCase` humps.
pub(crate) fn words(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let mut word = String::new();
    for (i, &ch) in chars.iter().enumerate() {
        let after_lower = i > 0 && chars[i - 1].is_ascii_lowercase();
        let acronym_end = i > 0
            && chars[i - 1].is_ascii_uppercase()
            && chars.get(i + 1).is_some_and(char::is_ascii_lowercase);
        let hump = ch.is_ascii_uppercase() && (after_lower || acronym_end);
        if !ch.is_ascii_alphabetic() || hump {
            flush_word(&mut word, &mut out);
        }
        if ch.is_ascii_alphabetic() {
            word.push(ch.to_ascii_lowercase());
        }
    }
    flush_word(&mut word, &mut out);
    out
}

fn flush_word(word: &mut String, out: &mut Vec<String>) {
    if word.len() >= 3 {
        out.push(std::mem::take(word));
    } else {
        word.clear();
    }
}

/// The words of an identifier that can tie a doc block to it.
fn name_words(name: &str) -> Vec<String> {
    let mut out = words(name);
    out.retain(|word| !STOP_WORDS.contains(&word.as_str()));
    out
}

/// How many of an identifier's words a doc text contains.
#[derive(Clone, Copy)]
struct Cover {
    hits: usize,
    total: usize,
}

impl Cover {
    fn at_least_half(self) -> bool {
        self.total > 0 && self.hits * 2 >= self.total
    }

    /// Whether this fraction is strictly greater than `other`'s; any hit
    /// exceeds an identifier with no words.
    fn exceeds(self, other: Cover) -> bool {
        self.hits * other.total.max(1) > other.hits * self.total
    }
}

/// Whether one word starts the other or both share [`SHARED_PREFIX`] letters.
pub(crate) fn same_word(a: &str, b: &str) -> bool {
    let shared = a.bytes().zip(b.bytes()).take_while(|(x, y)| x == y).count();
    shared == a.len().min(b.len()) || shared >= SHARED_PREFIX
}

fn cover(text_words: &[String], name: &[String]) -> Cover {
    let hits = name
        .iter()
        .filter(|word| text_words.iter().any(|text| same_word(word, text)))
        .count();
    Cover {
        hits,
        total: name.len(),
    }
}
