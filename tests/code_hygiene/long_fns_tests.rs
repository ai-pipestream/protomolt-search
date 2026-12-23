//! Tests of the merge-base rule for function length.

use crate::long_fns::{
    changes_since, entries, exceptions_expired, long_changed_functions, Changes, Version, FN_LINES,
};
use crate::merge_base_tests::Repo;

/// A function `name` spanning `lines` lines, signature to closing brace,
/// marked `#[test]` when `test` is set, each body line holding `fill`.
fn function(name: &str, lines: usize, test: bool, fill: &str) -> String {
    let attr = if test { "#[test]\n" } else { "" };
    let body = format!("    let _ = {fill};\n").repeat(lines - 2);
    format!("{attr}fn {name}() {{\n{body}}}\n")
}

fn long(name: &str, lines: usize) -> String {
    function(name, lines, true, "0")
}

fn version(path: &str, functions: &[String]) -> Version {
    let src = functions.join("\n");
    Version {
        path: path.to_string(),
        src,
    }
}

fn found(base: Vec<Version>, head: Vec<Version>) -> Vec<String> {
    long_changed_functions(&Changes { base, head })
}

#[test]
fn a_new_function_over_the_limit_is_reported_test_or_not() {
    let helper = function("long_helper", FN_LINES + 1, false, "0");
    let head = vec![version(
        "tests/new.rs",
        &[helper, long("at_limit", FN_LINES), long("long_test", 95)],
    )];
    assert_eq!(
        found(vec![], head),
        [
            "tests/new.rs:1 `long_helper` is 81L and new or changed".to_string(),
            format!(
                "tests/new.rs:{} `long_test` is 95L and new or changed",
                2 * FN_LINES + 6
            ),
        ]
    );
}

#[test]
fn a_long_function_passes_only_unchanged() {
    let base = || vec![version("tests/old.rs", &[long("case", 120)])];
    assert!(found(base(), vec![version("tests/old.rs", &[long("case", 120)])]).is_empty());
    let edited = function("case", 120, true, "1");
    assert_eq!(
        found(base(), vec![version("tests/old.rs", &[edited])]),
        ["tests/old.rs:2 `case` is 120L and new or changed"],
        "an edit of the same length is a change"
    );
    let shorter = vec![version("tests/old.rs", &[long("case", 100)])];
    assert_eq!(found(base(), shorter).len(), 1, "still over the limit");
    let split = vec![version("tests/old.rs", &[long("case", 80)])];
    assert!(found(base(), split).is_empty());
}

#[test]
fn a_function_moved_or_reindented_is_unchanged_but_a_renamed_one_is_new() {
    let base = || vec![version("tests/big.rs", &[long("case", 120)])];
    let nested = format!(
        "mod part {{\n{}}}\n",
        long("case", 120).replace('\n', "\n    ")
    );
    assert!(found(base(), vec![version("tests/big/part.rs", &[nested])]).is_empty());
    let renamed = vec![version("tests/big.rs", &[long("other_case", 120)])];
    assert_eq!(
        found(base(), renamed),
        ["tests/big.rs:2 `other_case` is 120L and new or changed"]
    );
}

#[test]
fn a_base_function_vouches_for_one_copy_of_itself_and_only_by_its_name() {
    let base = || vec![version("src/a.rs", &[long("run", 90)])];
    let copied = vec![
        version("src/a.rs", &[long("run", 90)]),
        version("src/b.rs", &[long("run", 90)]),
    ];
    assert_eq!(
        found(base(), copied),
        ["src/b.rs:2 `run` is 90L and new or changed"]
    );
    let shrunk_and_added = vec![version("src/a.rs", &[long("run", 60), long("main", 90)])];
    assert_eq!(found(base(), shrunk_and_added).len(), 1);
}

#[test]
fn a_listing_gives_both_sides_of_each_entry_and_refuses_the_rest() {
    let listing = "M\0src/a.rs\0A\0tests/new.rs\0D\0tests/gone.rs\0T\0src/t.rs\0";
    let own = |path: &str| Some(path.to_string());
    assert_eq!(
        entries(listing),
        Ok(vec![
            (own("src/a.rs"), own("src/a.rs")),
            (None, own("tests/new.rs")),
            (own("tests/gone.rs"), None),
            (own("src/t.rs"), own("src/t.rs")),
        ])
    );
    assert!(entries("R100\0tests/a.rs\0tests/b.rs\0").is_err());
    assert!(entries("U\0src/u.rs\0").is_err());
    assert!(entries("M\0").is_err());
}

#[test]
fn a_branch_that_adds_or_edits_a_long_test_function_fails() {
    let repo = Repo::new("long-fns");
    repo.write("tests/cases.rs", &long("long_case", 90));
    repo.write("tests/split.rs", &long("moved_case", 100));
    let base = repo.commit("long tests");
    repo.git(&["checkout", "-q", "-b", "topic"]);
    repo.git(&["mv", "tests/split.rs", "tests/split_part.rs"]);
    let beside = format!("{}\n{}", long("long_case", 90), long("x", 95));
    repo.write("tests/cases.rs", &beside);
    repo.commit("a 95-line test beside the 90-line one");
    let changes = changes_since(&repo.dir, &base).expect("the changes");
    assert_eq!(
        long_changed_functions(&changes),
        ["tests/cases.rs:94 `x` is 95L and new or changed"]
    );
    repo.write("tests/cases.rs", &function("long_case", 90, true, "1"));
    let changes = changes_since(&repo.dir, &base).expect("the changes");
    assert_eq!(
        long_changed_functions(&changes),
        ["tests/cases.rs:2 `long_case` is 90L and new or changed"],
        "an uncommitted edit is compared"
    );
}

/// A listed function, over its old length by the model lines, in a branch
/// whose base has or lacks the exception list.
fn listed_change(base_has_list: bool) -> Vec<String> {
    let path = "tests/turboembed_query.rs";
    let name = "one_pass_analyze_query_binds_structured_filters_across_lexical_dense_and_composite";
    let list = if base_has_list {
        "const MODEL_FIELD_EXCEPTIONS: &[(&str, &str, usize)] = &[];"
    } else {
        "const OTHER: usize = 0;"
    };
    let this_file = |src: &str| Version {
        path: "tests/code_hygiene/long_fns.rs".to_string(),
        src: src.to_string(),
    };
    let base = vec![version(path, &[long(name, 205)]), this_file(list)];
    let head = vec![
        version(path, &[long(name, 211)]),
        this_file("const MODEL_FIELD_EXCEPTIONS: &[(&str, &str, usize)] = &[];"),
    ];
    found(base, head)
}

#[test]
fn the_model_field_exceptions_apply_only_until_the_base_has_the_list() {
    assert!(
        listed_change(false).is_empty(),
        "on the branch that adds the list, a listed function may reach its length"
    );
    assert_eq!(
        listed_change(true).len(),
        1,
        "once the base holds the list, the same change is reported"
    );
}

#[test]
fn an_unchanged_list_means_the_base_holds_it() {
    let untouched = Changes {
        base: vec![version("tests/other.rs", &[])],
        head: vec![version("tests/other.rs", &[])],
    };
    assert!(exceptions_expired(&untouched));
    let added = Changes {
        base: vec![],
        head: vec![Version {
            path: "tests/code_hygiene/long_fns.rs".to_string(),
            src: "const MODEL_FIELD_EXCEPTIONS: &[(&str, &str, usize)] = &[];".to_string(),
        }],
    };
    assert!(
        !exceptions_expired(&added),
        "a branch adding the file has no base list"
    );
}
