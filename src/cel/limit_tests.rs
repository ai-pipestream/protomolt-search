//! The two ceilings on CEL source text: how deep it nests and how long
//! it is. Past either the front-end refuses; it never runs out of stack.

use super::value::VALUE_MAX_DEPTH;
use super::{compile_filter, compile_value, CelError, MAX_NESTING, MAX_SOURCE_BYTES};
use crate::filter::MAX_DEPTH;

/// What a spawned thread and a tokio worker get when nothing sets a
/// stack size.
const DEFAULT_THREAD_STACK: usize = 2 * 1024 * 1024;

type Compile = fn(&str) -> Result<(), CelError>;

fn filter(text: &str) -> Result<(), CelError> {
    compile_filter(text).map(drop)
}

fn value(text: &str) -> Result<(), CelError> {
    compile_value(text).map(drop)
}

/// One way to nest: `levels` levels of it around a fixed core.
struct Nesting {
    name: &'static str,
    compile: Compile,
    build: fn(usize) -> String,
}

fn wrapped(open: &str, core: &str, close: &str, levels: usize) -> String {
    format!("{}{core}{}", open.repeat(levels), close.repeat(levels))
}

/// Every construct that opens a level, in both grammars. The first five
/// of each grammar recurse in the parser; the chains build their depth
/// in a loop.
const NESTINGS: [Nesting; 17] = [
    Nesting {
        name: "filter parentheses",
        compile: filter,
        build: |n| wrapped("(", "a == 1", ")", n),
    },
    Nesting {
        name: "filter negation",
        compile: filter,
        build: |n| wrapped("!", "a", "", n),
    },
    Nesting {
        name: "filter unary minus",
        compile: filter,
        build: |n| format!("a == {}", wrapped("-", "1", "", n)),
    },
    Nesting {
        name: "filter list",
        compile: filter,
        build: |n| format!("a in {}", wrapped("[", "1", "]", n)),
    },
    Nesting {
        name: "filter call arguments",
        compile: filter,
        build: |n| wrapped("has(", "a", ")", n),
    },
    Nesting {
        name: "filter map key",
        compile: filter,
        build: |n| format!("{} == 1", wrapped("a[", "'k'", "]", n)),
    },
    Nesting {
        name: "filter method arguments",
        compile: filter,
        build: |n| wrapped("a.startsWith(", "'k'", ")", n),
    },
    Nesting {
        name: "filter method chain",
        compile: filter,
        build: |n| format!("a{}", ".size()".repeat(n)),
    },
    Nesting {
        name: "value parentheses",
        compile: value,
        build: |n| wrapped("(", "a + 1", ")", n),
    },
    Nesting {
        name: "value negation",
        compile: value,
        build: |n| wrapped("!", "a", "", n),
    },
    Nesting {
        name: "value unary minus",
        compile: value,
        build: |n| wrapped("-", "a", "", n),
    },
    Nesting {
        name: "value call arguments",
        compile: value,
        build: |n| wrapped("double(", "a", ")", n),
    },
    Nesting {
        name: "value ternary else",
        compile: value,
        build: |n| wrapped("a > 0 ? 1 : ", "2", "", n),
    },
    Nesting {
        name: "value additive chain",
        compile: value,
        build: |n| format!("a{}", " + a".repeat(n)),
    },
    Nesting {
        name: "value multiplicative chain",
        compile: value,
        build: |n| format!("a{}", " * a".repeat(n)),
    },
    Nesting {
        name: "value relation chain",
        compile: value,
        build: |n| format!("a{}", " < a".repeat(n)),
    },
    Nesting {
        name: "value method chain",
        compile: value,
        build: |n| format!("a{}", ".size()".repeat(n)),
    },
];

fn refuses_nesting(outcome: &Result<(), CelError>) -> bool {
    let needle = format!("nests deeper than {MAX_NESTING} levels");
    outcome
        .as_ref()
        .is_err_and(|refusal| refusal.message().contains(&needle))
}

/// The ceiling sits exactly at `MAX_NESTING` for every construct: that
/// many levels reach the compiler, which accepts them or refuses them
/// for its own reasons, and one more is refused for its depth.
#[test]
fn one_level_past_the_ceiling_is_refused_for_every_construct() {
    for nesting in &NESTINGS {
        let at = (nesting.compile)(&(nesting.build)(MAX_NESTING));
        assert!(
            !refuses_nesting(&at),
            "{}: {MAX_NESTING} levels were refused for depth",
            nesting.name
        );
        let past = (nesting.compile)(&(nesting.build)(MAX_NESTING + 1));
        assert!(
            refuses_nesting(&past),
            "{}: {} levels gave {:?}",
            nesting.name,
            MAX_NESTING + 1,
            past.map_err(|refusal| refusal.message().to_string())
        );
    }
}

/// Parentheses add no node, so the deepest accepted nesting of them
/// compiles to the tree the bare expression compiles to.
#[test]
fn parentheses_at_the_ceiling_compile_to_the_bare_expression() {
    let nested = wrapped("(", "a == 1", ")", MAX_NESTING);
    assert_eq!(
        compile_filter(&nested).unwrap(),
        compile_filter("a == 1").unwrap()
    );
    let nested = wrapped("(", "a + 1", ")", MAX_NESTING);
    assert_eq!(
        compile_value(&nested).unwrap(),
        compile_value("a + 1").unwrap()
    );
}

/// The ceiling is twice the compiled-tree caps so that the deepest tree
/// each compiler accepts still parses when every level of it is written
/// with a negation and a bracket. One level more is the compiler's
/// refusal, not the parser's.
#[test]
fn the_deepest_compiled_trees_parse_under_the_ceiling() {
    filter(&wrapped("!(", "a == 1", ")", MAX_DEPTH - 1)).unwrap();
    let past = filter(&wrapped("!(", "a == 1", ")", MAX_DEPTH)).unwrap_err();
    let needle = format!("deeper than {MAX_DEPTH} levels");
    assert!(past.message().contains(&needle), "{}", past.message());
    value(&wrapped("!(", "a > 1", ")", VALUE_MAX_DEPTH - 1)).unwrap();
    let past = value(&wrapped("!(", "a > 1", ")", VALUE_MAX_DEPTH)).unwrap_err();
    let needle = format!("deeper than {VALUE_MAX_DEPTH} levels");
    assert!(past.message().contains(&needle), "{}", past.message());
}

/// Width is not depth: a long membership list and a long disjunction
/// sit on one level.
#[test]
fn wide_expressions_are_not_deep() {
    let values: Vec<String> = (0..10_000).map(|v| format!("'v{v}'")).collect();
    filter(&format!("court in [{}]", values.join(", "))).unwrap();
    let terms: Vec<String> = (0..200).map(|v| format!("year == {v}")).collect();
    filter(&terms.join(" || ")).unwrap();
    let terms: Vec<String> = (0..200).map(|v| format!("a == {v}")).collect();
    value(&terms.join(" || ")).unwrap();
}

/// Text of exactly `MAX_SOURCE_BYTES` is read; one byte more is refused
/// before any of it is, blank text included.
#[test]
fn text_past_the_byte_ceiling_is_refused() {
    for (compile, core) in [(filter as Compile, "a == 1"), (value, "a + 1")] {
        let at = format!("{core}{}", " ".repeat(MAX_SOURCE_BYTES - core.len()));
        assert_eq!(at.len(), MAX_SOURCE_BYTES);
        compile(&at).unwrap();
        let past = format!("{at} ");
        let refusal = compile(&past).unwrap_err();
        let needle = format!(
            "{} bytes; the limit is {MAX_SOURCE_BYTES}",
            MAX_SOURCE_BYTES + 1
        );
        assert!(refusal.message().contains(&needle), "{}", refusal.message());
    }
    let blank = " ".repeat(MAX_SOURCE_BYTES + 1);
    assert!(filter(&blank).is_err());
}

/// Runs `body` on a thread with `stack` bytes of stack and waits for it.
fn on_a_stack_of(stack: usize, body: fn()) {
    let worker = std::thread::Builder::new()
        .name("cel-on-a-sized-stack".into())
        .stack_size(stack)
        .spawn(body)
        .unwrap();
    if let Err(panic) = worker.join() {
        std::panic::resume_unwind(panic);
    }
}

/// Text that nests far past the ceiling returns a refusal on a default
/// thread stack. Running out of stack aborts the process, so the check
/// runs in a child: a regression fails this test and leaves the rest of
/// the run standing.
#[test]
fn hostile_nesting_is_refused_on_a_default_thread_stack() {
    if crate::test_support::reexecuted_alone(
        "PIPESTREAM_SEARCH_CEL_HOSTILE_NESTING_TEST",
        "cel::limit_tests::hostile_nesting_is_refused_on_a_default_thread_stack",
        "hostile CEL nesting",
    ) {
        return;
    }
    on_a_stack_of(DEFAULT_THREAD_STACK, || {
        let parentheses = filter(&wrapped("(", "a == 1", ")", 1_500));
        assert!(refuses_nesting(&parentheses), "1,500 parentheses");
        let negations = filter(&wrapped("!", "has(a)", "", 10_000));
        assert!(refuses_nesting(&negations), "10,000 negations");
        for nesting in &NESTINGS {
            let outcome = (nesting.compile)(&(nesting.build)(50_000));
            assert!(refuses_nesting(&outcome), "{}", nesting.name);
        }
    });
}

/// The deepest nesting the front-end accepts is parsed, compiled and
/// dropped within half of a default thread stack, in an unoptimized
/// build: the ceiling leaves the caller's own frames their room.
#[test]
fn nesting_at_the_ceiling_fits_half_of_a_default_thread_stack() {
    if crate::test_support::reexecuted_alone(
        "PIPESTREAM_SEARCH_CEL_NESTING_STACK_TEST",
        "cel::limit_tests::nesting_at_the_ceiling_fits_half_of_a_default_thread_stack",
        "CEL nesting stack",
    ) {
        return;
    }
    on_a_stack_of(DEFAULT_THREAD_STACK / 2, || {
        for nesting in &NESTINGS {
            let outcome = (nesting.compile)(&(nesting.build)(MAX_NESTING));
            assert!(!refuses_nesting(&outcome), "{}", nesting.name);
        }
        // The tallest tree the parser builds: a node for every
        // precedence rule at each level, over a full run of operators.
        let tallest = format!(
            "{}a{}{}",
            "a || a && a < a + a * double(".repeat(MAX_NESTING),
            " + a".repeat(MAX_NESTING),
            ") ? 1 : 2".repeat(MAX_NESTING)
        );
        assert!(!refuses_nesting(&value(&tallest)), "tallest value tree");
        // The deepest recursion the predicate compiler sees: two
        // connectives at each level.
        let connectives = wrapped("a == 1 || a == 2 && (", "a == 3", ")", MAX_NESTING);
        assert!(
            !refuses_nesting(&filter(&connectives)),
            "nested connectives"
        );
    });
}
