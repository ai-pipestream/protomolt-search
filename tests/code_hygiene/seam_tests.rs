//! Unit tests for the building blocks of the spliced-rustdoc detector: item
//! extraction, seams, sentences and word matching.

use crate::rustdoc::{items, outline};
use crate::splice::{first_sentence, same_word, seams, words};

/// The seam indices of the doc block on the first item of `src`.
fn seam_lines(src: &str) -> Vec<usize> {
    seams(&items(src)[0].doc)
}

const NONE: [usize; 0] = [];

#[test]
fn a_seam_is_a_new_sentence_whose_first_word_fit_on_the_line_above() {
    let short_tail = "/// Persist the index to its configured path, if any. Shared by\n\
                      /// the flush RPC.\n\
                      /// A new provider image for the given dimension.\nfn x() {}\n";
    assert_eq!(seam_lines(short_tail), [2]);

    let exact_fit = "/// Aaaa bbbb.\n/// Cc dddd eeeef\n/// ffff.\nfn x() {}\n";
    assert_eq!(seam_lines(exact_fit), [1]);
    let one_letter_short = "/// Aaaa bbbb.\n/// Cc dddd eeee\n/// ffff.\nfn x() {}\n";
    assert_eq!(seam_lines(one_letter_short), NONE);

    let no_sentence_end =
        "/// Persist the index and\n/// Flush it to the configured path.\nfn x() {}\n";
    assert_eq!(seam_lines(no_sentence_end), NONE);
    let no_sentence_start =
        "/// Persist it, e.g.\n/// when the flush RPC arrives here.\nfn x() {}\n";
    assert_eq!(seam_lines(no_sentence_start), NONE);

    let question =
        "/// Is the shard sealed?\n/// Then the reader maps it in place here.\nfn x() {}\n";
    assert_eq!(seam_lines(question), [1]);
    let exclamation =
        "/// Never call this twice!\n/// The second call drops the map here.\nfn x() {}\n";
    assert_eq!(seam_lines(exclamation), [1]);

    let quoted = "/// Scores one clause. (See `--batch`.)\n\
                  /// `None` means the default batch of one row here.\nfn x() {}\n";
    assert_eq!(seam_lines(quoted), [1]);
}

#[test]
fn seams_stay_inside_one_prose_paragraph() {
    let paragraphs = "/// Short.\n///\n/// A much longer line of text here.\nfn x() {}\n";
    assert_eq!(seam_lines(paragraphs), NONE);

    let fenced = "/// ```text\n/// Short.\n/// A much longer line of text.\n/// ```\nfn x() {}\n";
    assert_eq!(seam_lines(fenced), NONE);

    let bullet = "/// - First item.\n/// Second sentence, longer than it.\nfn x() {}\n";
    assert_eq!(seam_lines(bullet), NONE);

    let quote = "/// > Quoted.\n/// Then a longer sentence follows.\nfn x() {}\n";
    assert_eq!(seam_lines(quote), NONE);

    let numbered = "/// 1. First.\n/// Then a longer sentence follows.\nfn x() {}\n";
    assert_eq!(seam_lines(numbered), NONE);

    let indented = "///   Indented.\n/// Then a longer sentence follows.\nfn x() {}\n";
    assert_eq!(seam_lines(indented), NONE);
}

#[test]
fn items_carry_their_docs_scopes_and_adjacency() {
    let src = "\
/// A.
pub(crate) const A: usize = 1;
const fn b<const N: usize>() -> [u8; N] { [0; N] }
impl<T> S<T> {
    /// Field-like docs stay off items.
    pub const C: Foo = Foo { x: 1 }
        .with(2);
    type Out = T;
}
struct S<T> {
    /// A field.
    pub type_name: T,
}
static mut D: u8 = 0;
macro_rules! e { () => {}; }
//// A banner, not a doc.
fn f() {}
";
    let parsed = items(src);
    let names: Vec<&str> = parsed.iter().map(|item| item.name).collect();
    assert_eq!(names, ["A", "b", "C", "Out", "S", "D", "e", "f"]);
    let documented: Vec<bool> = parsed.iter().map(|item| !item.doc.is_empty()).collect();
    assert_eq!(
        documented,
        [true, false, true, false, false, false, false, false]
    );
    assert_eq!(parsed[0].scope, parsed[1].scope);
    assert_eq!(parsed[2].scope, parsed[3].scope);
    assert_ne!(parsed[1].scope, parsed[2].scope);
    assert!(parsed[1].abuts(&parsed[0]));
    assert!(
        parsed[3].abuts(&parsed[2]),
        "a braced initializer ends at its `;`"
    );
    assert!(!parsed[4].abuts(&parsed[3]));
    assert!(parsed[5].abuts(&parsed[4]));
}

#[test]
fn items_keep_their_docs_across_attributes_and_qualifiers() {
    let src = "\
#![allow(dead_code)]
/// A.
pub async fn a() {}
/// B.
extern \"C\" fn b() {}
/// C.
extern fn c() {}
/// D.
default unsafe fn d() {}
/// E.
#[repr(C)]
pub(crate) union E {
    x: u8,
}
/// F.
static F: Foo = Foo { x: 1 }
    .with(2);
/// G.
type G = Wrapper<{ SIZE },
    Tail>;
fn h() {}
";
    let parsed = items(src);
    let names: Vec<&str> = parsed.iter().map(|item| item.name).collect();
    assert_eq!(names, ["a", "b", "c", "d", "E", "F", "G", "h"]);
    for item in &parsed[..7] {
        assert_eq!(item.doc.len(), 1, "`{}` lost its doc", item.name);
    }
    assert!(parsed[7].doc.is_empty());
    for pair in parsed.windows(2) {
        let (above, below) = (pair[0].name, pair[1].name);
        assert!(pair[1].abuts(&pair[0]), "`{below}` abuts `{above}`");
    }
}

#[test]
fn words_split_identifiers_and_match_on_a_shared_start() {
    assert_eq!(
        words("DEFAULT_SUGGEST_LIMIT"),
        ["default", "suggest", "limit"]
    );
    assert_eq!(words("HTTPRequest::new_v2"), ["http", "request", "new"]);
    assert_eq!(words("Bm25Reader's f64"), ["reader"]);

    assert!(same_word("parse", "parses"));
    assert!(same_word("mapped", "map"));
    assert!(same_word("publish", "publication"));
    assert!(!same_word("shard", "shared"));
    assert!(!same_word("names", "naming"));
}

#[test]
fn first_sentence_ends_at_a_terminator_followed_by_space() {
    assert_eq!(
        first_sentence("Drives (`src/bm25.rs`): one. Two."),
        "Drives (`src/bm25.rs`): one."
    );
    assert_eq!(first_sentence("Ends (quoted.) Next."), "Ends (quoted.");
    assert_eq!(first_sentence("No terminator"), "No terminator");
}

/// A file whose items sit in impls, modules, bodies, closures and a macro call.
const SCOPED: &str = "\
/// Top.
fn top() {}
impl<T> Shard<T> {
    /// Opens.
    fn open() {}
}
#[cfg(test)]
mod tests {
    impl Shard<u8> {
        /// Field doc.
        const N: u8 = 0;
    }
    fn open() {}
}
impl<T> Shard<T> {
    fn close() {}
}
impl Lanes for [(Shard<u8>, u16); 4] {
    fn lanes(pad: [u8; 2]) {
        const WIDTH: usize = 2;
    }
}
fn run() {
    spawn(move || {
        let lane = 1;
        fn inner() {
            const DEEP: u8 = 0;
        }
    });
}
thread_local!(static SLOT: u8 = 0);
mod after {
    fn last() {}
}
";

#[test]
fn items_and_doc_lines_carry_the_headers_of_their_scopes() {
    let parsed = outline(SCOPED);
    let paths: Vec<&str> = parsed.items.iter().map(|item| &*item.path).collect();
    assert_eq!(
        paths,
        [
            "",
            "/ impl T Shard T",
            "",
            "/ cfg test mod tests/ impl Shard u8",
            "/ cfg test mod tests",
            "/ impl T Shard T",
            "/ impl Lanes for Shard u8 u16",
            "/ impl Lanes for Shard u8 u16/ fn lanes pad u8",
            "",
            "/ fn run/ spawn move",
            "/ fn run/ spawn move/ fn inner",
            "",
            "/ mod after",
        ]
    );
    let keywords: Vec<&str> = parsed.items.iter().map(|item| item.keyword).collect();
    let kinds = [
        "fn", "fn", "mod", "const", "fn", "fn", "fn", "const", "fn", "fn", "const", "mod", "fn",
    ];
    assert_eq!(keywords, kinds);
    let docs: Vec<(&str, usize)> = parsed
        .docs
        .iter()
        .map(|(path, doc)| (&**path, doc.line))
        .collect();
    assert_eq!(
        docs,
        [
            ("", 1),
            ("/ impl T Shard T", 4),
            ("/ cfg test mod tests/ impl Shard u8", 10),
        ]
    );
}
