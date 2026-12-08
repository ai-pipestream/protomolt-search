//! Observations from the pinned TurboEmbed glossary for parity checks.

use std::sync::OnceLock;
use turbo_glossary::{Boundaries, Case, Glossary, TextMatcher};

#[derive(Debug)]
pub struct TurboOutcome {
    pub baseline: (u32, u32, u32),
    pub case_count: usize,
    pub tie_entry: u32,
    pub fingerprint: u64,
    pub reversed_fingerprint: u64,
}

fn entries(values: &[(&str, &str)]) -> Glossary {
    let mut glossary = Glossary::new();
    for (id, term) in values {
        glossary.push(id, term).unwrap();
    }
    glossary
}

fn every_boundary(text: &str) -> Boundaries {
    Boundaries::from_offsets(text.len() as u32, 0..=text.len() as u32)
}

fn fingerprint(matcher: &TextMatcher) -> u64 {
    let debug = format!("{matcher:?}");
    debug
        .rsplit("fingerprint: ")
        .next()
        .unwrap()
        .split(' ')
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

fn observe() -> TurboOutcome {
    let baseline = entries(&[("ny", "new york"), ("york", "york")]);
    let matcher = TextMatcher::new(&baseline, Case::Sensitive).unwrap();
    let mut matches = Vec::new();
    matcher.find("new york", &every_boundary("new york"), &mut matches);
    let first = &matches[0];
    let baseline = (first.entry.0, first.span.start, first.span.end);

    let case = entries(&[("strasse", "STRASSE")]);
    let matcher = TextMatcher::new(&case, Case::Insensitive).unwrap();
    let mut matches = Vec::new();
    matcher.find("Straße", &every_boundary("Straße"), &mut matches);
    let case_count = matches.len();

    let tied = entries(&[("zeta", "cat"), ("alpha", "cat")]);
    let matcher = TextMatcher::new(&tied, Case::Sensitive).unwrap();
    let mut matches = Vec::new();
    matcher.find("cat", &every_boundary("cat"), &mut matches);
    let tie_entry = matches[0].entry.0;

    let ordered = entries(&[("zeta", "dog"), ("alpha", "cat")]);
    let ordered = TextMatcher::new(&ordered, Case::Insensitive).unwrap();
    let reversed = entries(&[("alpha", "cat"), ("zeta", "dog")]);
    let reversed = TextMatcher::new(&reversed, Case::Insensitive).unwrap();
    TurboOutcome {
        baseline,
        case_count,
        tie_entry,
        fingerprint: fingerprint(&ordered),
        reversed_fingerprint: fingerprint(&reversed),
    }
}

pub fn outcome() -> &'static TurboOutcome {
    static OUTCOME: OnceLock<TurboOutcome> = OnceLock::new();
    OUTCOME.get_or_init(observe)
}
