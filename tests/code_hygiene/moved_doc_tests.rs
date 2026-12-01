//! Unit tests feeding two revisions of synthetic Rust to the merge-base rule.
//!
//! The rule is shown reporting every layout of an inserted item and staying
//! silent on the edits that keep a block with its item or remove it.

use crate::moved_doc::find_moved_docs;

const FIRST: &str = "/// Compute both raw legs for a hybrid query.\n";
const SECOND: &str = "/// Returns the vector leg first.\n";
const OWNER: &str = "fn compute_legs() {}\n";

fn base() -> String {
    format!("{FIRST}{SECOND}{OWNER}")
}

fn assert_clean(base: &str, head: &str) {
    let found = find_moved_docs("src/demo.rs", base, head);
    assert!(found.is_empty(), "unexpected findings: {found:#?}");
}

fn assert_one(base: &str, head: &str, line: usize, needles: &[&str]) {
    let found = find_moved_docs("src/demo.rs", base, head);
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

#[test]
fn an_item_inserted_under_a_block_is_reported_in_every_layout() {
    let layouts = [
        ("const SPLICED: usize = 1;\n", "`SPLICED`"),
        ("const SPLICED: usize = 1;\n\n", "`SPLICED`"),
        ("fn spliced() {}\n\n", "`spliced`"),
        (
            "/// The spliced one.\nconst SPLICED: usize = 1;\n",
            "`SPLICED`",
        ),
        (
            "/// The spliced one.\nconst SPLICED: usize = 1;\n\n",
            "`SPLICED`",
        ),
        ("/// Does it.\nfn spliced() {}\n", "`spliced`"),
        ("/// Does it.\nfn spliced() {}\n\n", "`spliced`"),
        ("fn one() {}\n\nfn two() {}\n\n", "`one`"),
    ];
    for (inserted, thief) in layouts {
        let head = format!("{FIRST}{SECOND}{inserted}{OWNER}");
        let line = 3 + inserted.matches('\n').count();
        let needles = [
            "`compute_legs` had the rustdoc block \"Compute both raw legs",
            "has no doc now",
            "stands at line 1, on ",
            thief,
            "move it back to `compute_legs`",
            "only if it now describes `",
        ];
        assert_one(&base(), &head, line, &needles);
    }
}

#[test]
fn an_inserted_impl_use_or_macro_call_is_reported() {
    for inserted in [
        "impl Node {}\n\n",
        "use std::fmt;\n",
        "thread_local!(static SLOT: u8 = 0);\n\n",
    ] {
        let head = format!("{FIRST}{SECOND}{inserted}{OWNER}");
        let line = 3 + inserted.matches('\n').count();
        let needles = ["line 1, above no named item", "describes the code under it"];
        assert_one(&base(), &head, line, &needles);
    }
}

#[test]
fn an_item_inserted_into_the_middle_of_a_block_is_reported() {
    let head = format!("{FIRST}fn spliced() {{}}\n{SECOND}{OWNER}");
    let needles = ["has only part of it now", "line 1, on `spliced`"];
    assert_one(&base(), &head, 4, &needles);

    let padded = format!("{}  \n{SECOND}fn spliced() {{}}\n{OWNER}", FIRST.trim_end());
    assert_one(&base(), &padded, 4, &["has no doc now"]);
    assert_one(&padded.replace("fn spliced() {}\n", ""), &padded, 4, &[]);
}

#[test]
fn the_owner_is_told_apart_from_items_of_the_same_name() {
    let method = |side: &str, inserted: &str| {
        format!(
            "impl {side} {{\n    /// Opens the {side} side.\n{inserted}    fn open() {{}}\n}}\n"
        )
    };
    let two_impls = format!("{}{}", method("A", ""), method("B", ""));
    let spliced = format!(
        "{}{}",
        method("A", ""),
        method("B", "    fn spliced() {}\n\n")
    );
    assert_one(
        &two_impls,
        &spliced,
        9,
        &["\"Opens the B side.\"", "line 6"],
    );

    let lane = |cfg: &str, inserted: &str| {
        format!("/// Reads one lane.\n{inserted}#[cfg({cfg})]\nfn read() {{}}\n")
    };
    let twins = format!("{}{}", lane("unix", ""), lane("windows", ""));
    let spliced = format!(
        "{}{}",
        lane("unix", ""),
        lane("windows", "fn spliced() {}\n")
    );
    assert_one(&twins, &spliced, 7, &["`read` had", "line 4, on `spliced`"]);

    let both = format!("{0}{0}", lane("unix", "fn spliced() {}\n"));
    let found = find_moved_docs("src/demo.rs", &twins, &both);
    assert_eq!(found.len(), 2, "{found:#?}");
    assert!(found[0].starts_with("src/demo.rs:4: `read` had"));
    assert!(found[1].starts_with("src/demo.rs:8: `read` had"));

    let bare_twin = format!("{}#[cfg(windows)]\nfn read() {{}}\n", lane("unix", ""));
    let copy = "/// Reads one lane.\nfn copy() {}\n#[cfg(windows)]";
    assert_clean(&bare_twin, &bare_twin.replace("#[cfg(windows)]", copy));
}

#[test]
fn an_item_is_not_taken_for_one_of_another_kind_and_findings_come_in_line_order() {
    let module = format!("{FIRST}mod legs {{}}\nfn legs() {{}}\n");
    let module_replaced = format!("{FIRST}fn other() {{}}\nfn legs() {{}}\n");
    assert_clean(&module, &module_replaced);

    let gap = "\n".repeat(8);
    let three = format!(
        "/// Zeta.\nfn zeta() {{}}\n{gap}/// Alpha.\nfn alpha() {{}}\n/// Mid.\nfn mid() {{}}\n"
    );
    let all_spliced = three
        .replace("fn zeta", "fn one() {}\nfn zeta")
        .replace("fn alpha", "fn two() {}\nfn alpha")
        .replace("fn mid", "fn three() {}\nfn mid");
    let found = find_moved_docs("src/demo.rs", &three, &all_spliced);
    let owners: Vec<&str> = found
        .iter()
        .map(|finding| &finding[..finding.find(" had").unwrap_or(0)])
        .collect();
    let in_line_order = [
        "src/demo.rs:3: `zeta`",
        "src/demo.rs:14: `alpha`",
        "src/demo.rs:17: `mid`",
    ];
    assert_eq!(owners, in_line_order);
}

#[test]
fn a_block_that_stays_with_its_item_is_clean() {
    let reworded = format!("/// Compute the two raw legs of a hybrid query.\n{SECOND}{OWNER}");
    assert_clean(&base(), &reworded);

    let padded = format!("/// Compute both raw legs for a hybrid query.  \n{SECOND}{OWNER}");
    assert_clean(&base(), &padded);

    let neighbor = "/// The other one.\nfn other() {}\n";
    let moved_together = format!("{neighbor}\n{}", base());
    assert_clean(&format!("{}\n{neighbor}", base()), &moved_together);

    let into_a_module = format!("mod legs {{\n{}}}\n", base());
    assert_clean(&base(), &into_a_module);

    let renamed = format!("{FIRST}{SECOND}fn compute_both_legs() {{}}\n");
    assert_clean(&base(), &renamed);

    let attribute_added = format!("{FIRST}{SECOND}#[inline]\n// Hot.\n{OWNER}");
    assert_clean(&base(), &attribute_added);

    let item_added_elsewhere = format!("fn spliced() {{}}\n\n{}fn tail() {{}}\n", base());
    assert_clean(&base(), &item_added_elsewhere);
}

#[test]
fn a_block_that_is_removed_or_handed_over_is_clean() {
    assert_clean(&base(), "fn unrelated() {}\n");
    assert_clean(&base(), OWNER);

    let copied = format!("{FIRST}{SECOND}fn copy() {{}}\n\n{}", base());
    assert_clean(&base(), &copied);

    let handed_down = format!("{OWNER}\n{FIRST}{SECOND}fn inner() {{}}\n");
    assert_clean(&base(), &handed_down);

    let into_another_scope = format!("impl Node {{\n{FIRST}{SECOND}fn inner() {{}}\n}}\n{OWNER}");
    assert_clean(&base(), &into_another_scope);

    let owner_redocumented = format!("{FIRST}{SECOND}fn inner() {{}}\n\n/// Wraps it.\n{OWNER}");
    assert_clean(&base(), &owner_redocumented);

    let twin = format!("{FIRST}{SECOND}fn twin() {{}}\n\n{}", base());
    let dropped_below_its_twin = format!("{FIRST}{SECOND}fn twin() {{}}\n\n{OWNER}");
    assert_clean(&twin, &dropped_below_its_twin);
}

#[test]
fn putting_a_spliced_block_back_on_its_owner_is_clean() {
    let spliced = format!("{FIRST}{SECOND}const SPLICED: usize = 1;\n\n{OWNER}");
    let repaired = format!("const SPLICED: usize = 1;\n\n{}", base());
    assert_clean(&spliced, &repaired);
}

#[test]
fn taking_a_fused_block_apart_is_clean_whichever_way_its_parts_go() {
    let fused = "/// Does y.\n/// Does x.\nfn x() {}\n";
    let y_above = format!("fn y() {{}}\n\n{fused}");
    let apart = "/// Does y.\nfn y() {}\n\n/// Does x.\nfn x() {}\n";
    assert_clean(&y_above, apart);

    let y_below = format!("{fused}fn y() {{}}\n");
    assert_clean(&y_below, apart);
    assert_clean(&y_below, "/// Does x.\nfn x() {}\n/// Does y.\nfn y() {}\n");

    let new_in_the_middle = "/// Does y.\nfn new() {}\n/// Does x.\nfn x() {}\nfn y() {}\n";
    assert_one(&y_below, new_in_the_middle, 4, &["only part of it"]);
}

#[test]
fn an_unchanged_doc_of_another_item_is_not_taken_for_the_lost_block() {
    let id = "/// Returns the id.\n";
    let both = format!("{id}fn a() {{}}\n{id}fn b() {{}}\n");
    let moved_below = format!("{id}fn a() {{}}\nfn b() {{}}\n{id}fn c() {{}}\n");
    assert_clean(&both, &moved_below);

    let spliced = format!("{id}fn a() {{}}\n{id}fn c() {{}}\nfn b() {{}}\n");
    assert_one(&both, &spliced, 5, &["`b` had", "line 3, on `c`"]);

    let dropped_under_a_renamed_twin = format!("{id}fn a2() {{}}\nfn b() {{}}\n");
    assert_clean(&both, &dropped_under_a_renamed_twin);

    let method = |inserted: &str| format!("impl S {{\n{id}{inserted}fn b() {{}}\n}}\n");
    let same_name_outside = format!("{id}fn a() {{}}\n{}", method(""));
    let spliced_inside = format!("{id}fn a() {{}}\n{}", method("fn a() {}\n"));
    assert_one(&same_name_outside, &spliced_inside, 6, &["line 4, on `a`"]);
}

#[test]
fn an_existing_item_moved_under_a_block_is_reported() {
    let before = format!("fn old() {{}}\n\n{}", base());
    let moved = format!("{FIRST}{SECOND}fn old() {{}}\n\n{OWNER}");
    assert_one(&before, &moved, 5, &["line 1, on `old`"]);
}

#[test]
fn the_holder_and_the_quoted_line_are_the_ones_the_block_points_at() {
    let ruled = format!("///\n{FIRST}{OWNER}");
    let spliced = format!("///\n{FIRST}mod compute_legs {{}}\n{OWNER}");
    let needles = ["\"Compute both raw legs", "line 1, on `compute_legs`"];
    assert_one(&ruled, &spliced, 4, &needles);

    let after_another = format!("/// A.\nfn a() {{}}\n{}", base());
    let under_its_doc = format!("/// A.\n{FIRST}{SECOND}fn spliced() {{}}\n{OWNER}");
    assert_one(&after_another, &under_its_doc, 5, &["line 2, on `spliced`"]);

    let owner_rewritten = format!("{FIRST}fn spliced() {{}}\n{SECOND}/// And more.\n{OWNER}");
    assert_clean(&base(), &owner_rewritten);
}

#[test]
fn a_block_without_a_letter_is_not_tracked() {
    let ruled = format!("/// ----\n{OWNER}");
    let spliced = format!("/// ----\nconst SPLICED: usize = 1;\n{OWNER}");
    assert_clean(&ruled, &spliced);
    assert_clean("", &spliced);
}
