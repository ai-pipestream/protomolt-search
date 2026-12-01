//! Unit tests feeding synthetic Rust snippets to the spliced-rustdoc rules.
//!
//! Each rule is shown firing on the defect it targets and staying silent on
//! the nearest legitimate shape: a reworded doc, a documented neighbor, a
//! neighbor in another scope, an equally good match for the item itself.

use crate::splice::find_splices;

fn findings(src: &str) -> Vec<String> {
    find_splices("src/demo.rs", src)
}

fn assert_clean(src: &str) {
    let found = findings(src);
    assert!(found.is_empty(), "unexpected findings: {found:#?}");
}

fn assert_one(src: &str, line: usize, needles: &[&str]) {
    let found = findings(src);
    assert_eq!(found.len(), 1, "expected one finding: {found:#?}");
    let prefix = format!("src/demo.rs:{line}: ");
    assert!(found[0].starts_with(&prefix), "wrong line: {}", found[0]);
    for needle in needles {
        assert!(
            found[0].contains(needle),
            "missing {needle:?}: {}",
            found[0]
        );
    }
}

const SESSION_DOC: &str = "/// One batch session's key and the input indices it serves.\n";
const SESSION_TYPE: &str = "type SessionGroup<'a> = (Key<'a>, Vec<usize>);\n";

#[test]
fn item_inserted_between_doc_and_column_zero_item_is_stolen() {
    assert_clean(&format!("{SESSION_DOC}{SESSION_TYPE}"));

    let spliced = format!("{SESSION_DOC}const SPLICED: usize = 1;\n{SESSION_TYPE}");
    assert_one(&spliced, 2, &["`SPLICED`", "names `SessionGroup`"]);

    let above_an_attribute =
        format!("{SESSION_DOC}const SPLICED: usize = 1;\n#[allow(unused)]\n{SESSION_TYPE}");
    assert_one(&above_an_attribute, 2, &["names `SessionGroup`"]);

    let stop_word_name = format!("{SESSION_DOC}fn new() -> Self {{\n    Self\n}}\n{SESSION_TYPE}");
    assert_one(&stop_word_name, 2, &["`new`", "names `SessionGroup`"]);
}

#[test]
fn item_inserted_between_doc_and_indented_method_is_stolen() {
    let src = "impl Node {\n    \
               /// Compute both raw legs for a hybrid query.\n    \
               const SPLICED: usize = 1;\n    \
               fn compute_legs(&self) {}\n}\n";
    assert_one(src, 3, &["`SPLICED`", "names `compute_legs`"]);
}

#[test]
fn stolen_needs_an_undocumented_neighbor_on_the_next_line_that_the_doc_names() {
    let reworded = "/// Run the lexical and vector halves of a hybrid query.\n\
                    fn compute_legs() {}\nfn helper() {}\n";
    assert_clean(reworded);

    let blank_line_between = format!("{SESSION_DOC}const SPLICED: usize = 1;\n\n{SESSION_TYPE}");
    assert_clean(&blank_line_between);

    let neighbor_documented =
        format!("{SESSION_DOC}const SPLICED: usize = 1;\n/// The group.\n{SESSION_TYPE}");
    assert_clean(&neighbor_documented);

    let doc_names_its_own_item =
        format!("/// Sessions spliced per batch.\nconst SPLICED: usize = 1;\n{SESSION_TYPE}");
    assert_clean(&doc_names_its_own_item);

    let doc_names_neither = "/// Upper bound.\nconst LIMIT: usize = 1;\nconst FLOOR: usize = 0;\n";
    assert_clean(doc_names_neither);

    let names_a_third_of_the_neighbor =
        "/// Upper bound on one scan.\nconst LIMIT: usize = 1;\nfn scan_shard_columns() {}\n";
    assert_clean(names_a_third_of_the_neighbor);

    let neighbor_is_all_stop_words = "/// A new set.\nconst LIMIT: usize = 1;\nfn new() {}\n";
    assert_clean(neighbor_is_all_stop_words);
}

const FUSED_ORPHAN: &str = "\
/// Recover an interrupted catalog swap, then refuse a catalog opened
/// under another collection. Returns its generation.
/// Refuse a shard directory still holding retired single-image
/// artifacts, by name.
fn refuse_retired_artifacts() {}

fn recover_open_paths() -> bool {
    false
}
";

#[test]
fn fused_block_naming_an_undocumented_item_below_is_flagged() {
    assert_one(
        FUSED_ORPHAN,
        3,
        &[
            "`refuse_retired_artifacts`",
            "names `recover_open_paths`",
            "move it to `recover_open_paths`",
            "say so in its first sentence",
        ],
    );

    let owner_documented = FUSED_ORPHAN.replace(
        "\nfn recover_open_paths",
        "\n/// Recover.\nfn recover_open_paths",
    );
    assert_clean(&owner_documented);

    let item_without_name_words = FUSED_ORPHAN.replace("refuse_retired_artifacts", "new");
    assert_one(
        &item_without_name_words,
        3,
        &[
            "names `recover_open_paths`",
            "give `recover_open_paths` its own doc",
        ],
    );

    let owner_in_another_scope = FUSED_ORPHAN.replace(
        "\nfn recover_open_paths",
        "\nimpl Node {\nfn recover_open_paths",
    ) + "}\n";
    assert_clean(&owner_in_another_scope);
}

#[test]
fn fused_owner_is_sought_among_the_next_four_items_of_the_scope() {
    let with_fillers = |count: usize| {
        let fillers: String = (0..count)
            .map(|i| format!("\n/// Filler.\nfn filler_{i}() {{}}\n"))
            .collect();
        FUSED_ORPHAN.replace("{}\n\nfn recover", &format!("{{}}\n{fillers}\nfn recover"))
    };
    assert_one(&with_fillers(3), 3, &["names `recover_open_paths`"]);
    assert_clean(&with_fillers(4));
}

#[test]
fn fused_owner_must_be_named_better_than_the_summary_names_the_item() {
    let named_in_a_later_sentence = "\
/// Verify every recorded section against the mapped bytes. A mismatch
/// is an error that names the section.
/// The names of the integrity sections, in file order (empty when
/// the file has no table).
fn integrity_section_names() {}

fn verify_integrity() {}
";
    assert_one(named_in_a_later_sentence, 3, &["names `verify_integrity`"]);

    let tie = "\
/// One shard scan queued for a batched kernel pass.
/// One completed shard scan, with the handshake flags that let the caller refuse.
struct ScanOutcome;

struct ScanJob;
";
    assert_clean(tie);
}

const FUSED_SHIFT: &str = "\
/// One shard scan queued for a batched kernel pass.
/// The shard-owner gRPC service. Cheap to clone (state is shared).
#[derive(Clone)]
pub struct NodeServiceImpl {
    state: u8,
}
";

#[test]
fn fused_block_whose_first_sentence_names_another_subject_is_flagged() {
    assert_one(
        FUSED_SHIFT,
        2,
        &[
            "`NodeServiceImpl`",
            "first sentence does not name",
            "open it with what `NodeServiceImpl` is",
        ],
    );

    let one_subject = FUSED_SHIFT.replace("One shard scan queued", "One node service queued");
    assert_clean(&one_subject);

    let named_only_later = FUSED_SHIFT.replace(
        "The shard-owner gRPC service. Cheap to clone (state is shared).",
        "The shard-owner gRPC half. The service state is shared.",
    );
    assert_clean(&named_only_later);
}

#[test]
fn a_new_sentence_on_a_new_line_without_a_second_subject_is_not_a_splice() {
    assert_clean(
        "/// Exact ordering of a non-NaN double against an unsigned integer.\n\
         /// The 2^64 boundary is exact; within it the integer part fits in u64.\n\
         pub fn cmp_f64_u64() {}\n\nfn helper() {}\n",
    );

    let later_paragraph = "\
/// Returns the number of seconds since the epoch.
///
/// Note that this ignores the zone offset.
/// The true timestamp counts seconds since the epoch in UTC instead.
pub fn timestamp() -> i64 {
    0
}
";
    assert_clean(later_paragraph);
}

#[test]
fn blank_line_between_doc_and_item_is_detached() {
    assert_one("/// Doc.\n\nfn x() {}\n", 2, &["blank line", "`x`"]);
    assert_one(
        "/// Doc.\n#[inline]\n\nfn x() {}\n",
        3,
        &["blank line", "`x`"],
    );
    assert_one(
        "/// First.\n\n/// Second.\nfn x() {}\n",
        2,
        &["blank line", "`x`"],
    );
    assert_one(
        "/// Doc.\n\n#[inline]\n\nfn x() {}\n",
        2,
        &["blank line", "`x`"],
    );
    assert_clean("/// Doc.\n// Why it is inline.\n#[inline]\nfn x() {}\n");
    assert_clean("/// Doc.\n/* Why it is\n   inline. */\n#[inline]\nfn x() {}\n");
    assert_clean("#[inline]\n\nfn x() {}\n");
    assert_clean("#[inline]\n\n/// Doc.\nfn x() {}\n");
}
