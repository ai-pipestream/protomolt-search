//! Tests of the merge-base rule for function length.

use crate::fn_growth::{changes_since, grown_functions, rust_entries, Changes, Version, FN_LINES};
use crate::merge_base_tests::Repo;

/// A function `name` spanning `lines` lines, signature to closing brace,
/// marked `#[test]` when `test` is set.
fn function(name: &str, lines: usize, test: bool) -> String {
    let attr = if test { "#[test]\n" } else { "" };
    let body = "    let _ = 0;\n".repeat(lines - 2);
    format!("{attr}fn {name}() {{\n{body}}}\n")
}

fn version(path: &str, functions: &[String]) -> Version {
    let src = functions.join("\n");
    Version {
        path: path.to_string(),
        src,
    }
}

fn found(base: Vec<Version>, head: Vec<Version>) -> Vec<String> {
    grown_functions(&Changes { base, head })
}

#[test]
fn a_new_function_over_the_limit_is_reported_test_or_not() {
    let at_limit = function("at_limit", FN_LINES, true);
    let long_test = function("long_test", 95, true);
    let long_helper = function("long_helper", FN_LINES + 1, false);
    let head = vec![version("tests/new.rs", &[long_helper, at_limit, long_test])];
    assert_eq!(
        found(vec![], head),
        [
            "tests/new.rs:1 `long_helper` is 81L and new".to_string(),
            format!(
                "tests/new.rs:{} `long_test` is 95L and new",
                2 * FN_LINES + 6
            ),
        ]
    );
}

#[test]
fn a_long_function_may_change_and_shrink_but_not_grow() {
    let base = || vec![version("tests/old.rs", &[function("long", 120, true)])];
    let same = vec![version("tests/old.rs", &[function("long", 120, true)])];
    assert!(found(base(), same).is_empty());
    let shorter = vec![version("tests/old.rs", &[function("long", 100, true)])];
    assert!(found(base(), shorter).is_empty());
    let longer = vec![version("tests/old.rs", &[function("long", 121, true)])];
    assert_eq!(
        found(base(), longer),
        ["tests/old.rs:2 `long` is 121L, grown from 120L"]
    );
}

#[test]
fn a_function_moved_to_another_file_keeps_its_length_but_a_renamed_one_is_new() {
    let base = || vec![version("tests/big.rs", &[function("long", 120, true)])];
    let moved = vec![version("tests/big/part.rs", &[function("long", 120, true)])];
    assert!(found(base(), moved).is_empty());
    let renamed = vec![version("tests/big.rs", &[function("longer", 120, true)])];
    assert_eq!(
        found(base(), renamed),
        ["tests/big.rs:2 `longer` is 120L and new"]
    );
}

#[test]
fn a_second_long_function_of_one_name_is_reported() {
    let base = vec![version("src/a.rs", &[function("run", 90, false)])];
    let head = vec![
        version("src/a.rs", &[function("run", 90, false)]),
        version("src/b.rs", &[function("run", 85, false)]),
    ];
    assert_eq!(found(base, head), ["src/b.rs:1 `run` is 85L and new"]);
}

#[test]
fn a_listing_gives_both_sides_of_each_rust_entry() {
    let listing = "M\0src/a.rs\0A\0tests/new.rs\0D\0tests/gone.rs\0\
                   R087\0tests/big.rs\0tests/big/part.rs\0M\0README.md\0\
                   R100\0notes.txt\0src/notes.rs\0";
    let own = |path: &str| Some(path.to_string());
    assert_eq!(
        rust_entries(listing),
        [
            (own("src/a.rs"), own("src/a.rs")),
            (None, own("tests/new.rs")),
            (own("tests/gone.rs"), None),
            (own("tests/big.rs"), own("tests/big/part.rs")),
            (None, own("src/notes.rs")),
        ]
    );
}

#[test]
fn a_branch_that_grows_or_adds_a_long_test_function_fails() {
    let repo = Repo::new("fn-growth");
    let long = function("long_case", 90, true);
    repo.write("tests/cases.rs", &long);
    repo.write("tests/split.rs", &function("moved_case", 100, true));
    let base = repo.commit("long tests");
    repo.git(&["checkout", "-q", "-b", "topic"]);
    repo.git(&["mv", "tests/split.rs", "tests/split_part.rs"]);
    repo.write(
        "tests/cases.rs",
        &format!("{long}\n{}", function("x", 95, true)),
    );
    repo.commit("a 95-line test beside the 90-line one");
    let changes = changes_since(&repo.dir, &base).expect("the changes");
    assert_eq!(
        grown_functions(&changes),
        ["tests/cases.rs:94 `x` is 95L and new"]
    );
    repo.write("tests/cases.rs", &function("long_case", 91, true));
    let changes = changes_since(&repo.dir, &base).expect("the changes");
    assert_eq!(
        grown_functions(&changes),
        ["tests/cases.rs:2 `long_case` is 91L, grown from 90L"],
        "an uncommitted edit is compared"
    );
}
