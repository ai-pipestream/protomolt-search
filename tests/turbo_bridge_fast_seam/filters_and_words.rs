//! What a query keeps once the analyzer read filters in it: a predicate for
//! each filter that has a column, and every word that no predicate stands for.

use super::*;

/// The predicate and the text left of "batteries in 2024" when the analyzer
/// reads the date as `interval`: its start and its end, each with whether it
/// belongs to the interval. The comparison word must not matter.
fn bind_interval(interval: [Option<(i64, bool)>; 2]) -> (String, String) {
    let analyzer = OnePassQueryBuilder::new().build().unwrap();
    let mut plan = analyzer.analyze("batteries in 2024").unwrap();
    assert_eq!(plan.filters.len(), 1);
    let [start, end] = interval;
    let mut answers = Vec::new();
    for op in [Op::Eq, Op::Gt, Op::Gte, Op::Lt, Op::Lte, Op::Range] {
        plan.filters[0].comparison = op;
        let P::Temporal(t) = &mut plan.filters[0].payload else {
            unreachable!()
        };
        t.start_epoch_seconds = start.map(|(seconds, _)| seconds);
        t.end_epoch_seconds = end.map(|(seconds, _)| seconds);
        t.start_inclusive = start.is_some_and(|(_, belongs)| belongs);
        t.end_inclusive = end.is_some_and(|(_, belongs)| belongs);
        let bound = bind_one_pass_query(&plan, &columns(), None).unwrap();
        let compiled = pipestream_search::cel::compile_filter(&bound.synthesized_cel).unwrap();
        assert_eq!(bound.filter_expr, compiled);
        let selectivity = if compiled.is_some() { 0.20 } else { 1.0 };
        assert_eq!(bound.estimated_selectivity, selectivity);
        answers.push((bound.synthesized_cel, bound.residual_text));
    }
    answers.dedup();
    assert_eq!(answers.len(), 1, "the comparison word changed the answer");
    answers.remove(0)
}

#[test]
fn a_date_filter_has_the_ends_the_analyzer_read() {
    let with = |seconds| Some((seconds, true));
    let without = |seconds| Some((seconds, false));
    for (interval, expected) in [
        (
            [with(1), without(2)],
            "(doc_date >= 1000000 && doc_date < 2000000)",
        ),
        (
            [without(1), with(2)],
            "(doc_date > 1000000 && doc_date <= 2000000)",
        ),
        (
            [with(4), with(4)],
            "(doc_date >= 4000000 && doc_date <= 4000000)",
        ),
        ([with(4), None], "doc_date >= 4000000"),
        ([without(4), None], "doc_date > 4000000"),
        ([None, without(4)], "doc_date < 4000000"),
        ([None, with(4)], "doc_date <= 4000000"),
        ([with(i64::MIN), None], "doc_date >= -9223372036854775808"),
        ([None, without(i64::MAX)], "doc_date < 9223372036854775807"),
    ] {
        let bound = bind_interval(interval);
        assert_eq!(bound, (expected.into(), "batteries".into()));
    }
}

#[test]
fn a_date_no_instant_is_in_leaves_its_words_in_the_query() {
    for interval in [
        [None, None],
        [Some((2, true)), Some((1, true))],
        [Some((2, true)), Some((2, false))],
    ] {
        let bound = bind_interval(interval);
        assert_eq!(bound, (String::new(), "batteries in 2024".into()));
    }
}

/// Every kind of filter the analyzer reads: without a column to filter on
/// its words stay, with the date column alone only the date leaves, and
/// with every column only the words nothing stands for are left.
#[test]
fn words_leave_the_query_only_for_a_predicate_that_stands_for_them() {
    let query = "batteries over $5000 under 25 kg before 2024 from Berlin ops@acme.example";
    let analyzer = OnePassQueryBuilder::new().build().unwrap();
    let plan = analyzer.analyze(query).unwrap();
    assert_eq!(plan.filters.len(), 5, "{:?}", plan.filters);
    let bind = |columns: NlpColumnSpec| bind_one_pass_query(&plan, &columns, None).unwrap();

    let none = bind(NlpColumnSpec::default());
    assert_eq!(none.synthesized_cel, "");
    assert_eq!(none.residual_text, query);
    assert_eq!(none.estimated_selectivity, 1.0);

    let date = bind(NlpColumnSpec {
        date_column: columns().date_column,
        ..Default::default()
    });
    assert_eq!(date.synthesized_cel, "doc_date < 1704067200000000");
    assert_eq!(
        date.residual_text,
        "batteries over $5000 under 25 kg from Berlin ops@acme.example"
    );

    assert_eq!(bind(columns()).residual_text, "batteries from");
}

/// The analyzer is another crate: a span from it that names no part of the
/// query fails that query, and the coordinator goes on.
#[test]
fn a_span_that_is_no_part_of_the_query_is_an_error() {
    let analyzer = OnePassQueryBuilder::new().build().unwrap();
    let query = "café in 2024";
    let mut plan = analyzer.analyze(query).unwrap();
    assert_eq!(plan.filters.len(), 1);
    let past_the_end = query.len() as u32 + 1;
    for (start, end) in [
        (4, 13),
        (0, 4),
        (6, past_the_end),
        (past_the_end, 99),
        (9, 6),
    ] {
        plan.filters[0].span = Span { start, end };
        let refused = bind_one_pass_query(&plan, &columns(), None).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Internal, "{start}..{end}");
        assert!(refused.message().contains(&format!("{start}..{end}")));
        // Without a column no predicate stands for the span, so it is not read.
        let bound = bind_one_pass_query(&plan, &NlpColumnSpec::default(), None).unwrap();
        assert_eq!(bound.residual_text, query);
    }
}

/// When filters stand for all but stop words, the whole query ranks and no
/// document has to contain it. Without a filter, or with a word or a phrase
/// that no filter stands for, the words decide.
#[test]
fn a_query_that_filters_stand_for_is_searched_whole() {
    let analyzer = OnePassQueryBuilder::new().build().unwrap();
    for (query, text, filters, alone) in [
        ("in 2024", "in 2024", true, true),
        ("from Berlin", "from Berlin", true, true),
        ("the $5000", "the $5000", true, true),
        ("from Berlin in 2024", "from Berlin in 2024", true, true),
        ("the who in 2024", "the who in 2024", true, true),
        ("batteries in 2024", "batteries", true, false),
        ("in 2024 for 3 days", "for 3 days", true, false),
        ("at 3pm", "at 3pm", false, false),
        ("the who", "the who", false, false),
    ] {
        let plan = analyzer.analyze(query).unwrap();
        let bound = bind_one_pass_query(&plan, &columns(), None).unwrap();
        assert_eq!(bound.filter_expr.is_some(), filters, "{query}");
        assert_eq!(bound.residual_text, text, "{query}");
        assert_eq!(bound.filters_alone, alone, "{query}");
    }
}

/// The body index keeps "at&t", "c++" and stop words whole, so a query must
/// ask for them as the index has them.
#[test]
fn the_terms_left_are_the_terms_of_the_body_index() {
    let analyzer = OnePassQueryBuilder::new().build().unwrap();
    for (query, expected) in [
        ("AT&T outages", vec!["at&t", "outag"]),
        ("C++ kits before 2024", vec!["c++", "kit"]),
        ("the who tour", vec!["the", "tour", "who"]),
    ] {
        let plan = analyzer.analyze(query).unwrap();
        let mut terms = bind_one_pass_query(&plan, &columns(), None)
            .unwrap()
            .residual_terms()
            .unwrap();
        terms.sort_unstable();
        assert_eq!(terms, expected, "{query}");
    }
}
