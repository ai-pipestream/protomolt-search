use super::*;

const DAY: i64 = 86_400;

fn seconds(text: &str) -> i64 {
    DateTime::parse(text).unwrap().local_seconds()
}

fn reader(now: i64) -> QueryReader {
    let columns = NlpColumnSpec::default();
    QueryReader::new(OnePassQueryBuilder::new, columns, QueryMoment(now)).unwrap()
}

/// What `reader` reads in `text` when it is asked at `moment`.
fn read(reader: &QueryReader, text: &str, moment: i64) -> String {
    shown(&reader.read(text, QueryMoment(moment)).unwrap())
}

fn shown(plan: &OnePassQueryPlan) -> String {
    let filters: Vec<_> = plan
        .filters
        .iter()
        .map(|f| (&f.surface, f.comparison, &f.payload))
        .collect();
    format!("{filters:?} in {}", plan.free_text)
}

const PHRASES: [&str; 48] = [
    "today",
    "yesterday",
    "since yesterday",
    "until tomorrow",
    "the day before yesterday",
    "1 day ago",
    "earlier today",
    "later today",
    "this week",
    "last week",
    "later this week",
    "in the last 7 days",
    "before last Tuesday",
    "this Wednesday",
    "Monday",
    "on Tuesday",
    "last weekend",
    "this month",
    "last month",
    "month to date",
    "end of last month",
    "in March",
    "on December 31",
    "on the 1st",
    "this quarter",
    "Q4",
    "last summer",
    "Christmas",
    "this year",
    "last year",
    "year to date",
    "the last decade",
    "the 90s",
    "in 2024",
    "since March 1, 2024",
    "for 3 days",
    "every Monday",
    "3pm",
    "now",
    "this morning",
    "last night",
    "yesterday at 3pm",
    "in the last hour",
    "in the last 48 hours",
    "2 hours ago",
    "past 90 minutes",
    "30 seconds ago",
    "last week and 2 hours ago",
];

/// The analyzer of the day stands in for one of the exact second only where
/// both read the same.
#[test]
fn a_query_reads_as_with_an_analyzer_for_its_second() {
    for text in [
        "2024-02-29T22:00:00",
        "2024-12-30T06:30:00",
        "2024-12-31T00:00:01",
        "2024-12-31T23:59:59",
        "2025-01-01T13:14:15",
    ] {
        let now = seconds(text);
        let reader = reader(now);
        let exact = OnePassQueryBuilder::new()
            .with_reference_datetime(DateTime::parse(text).unwrap())
            .build()
            .unwrap();
        for phrase in PHRASES {
            let query = format!("recalls {phrase}");
            let expected = shown(&exact.analyze(&query).unwrap());
            assert_eq!(read(&reader, &query, now), expected, "{phrase} at {text}");
        }
    }
}

/// A date without a year is unclear all through its day, the first second
/// included.
#[test]
fn a_day_is_as_unclear_at_its_start_as_after_it() {
    let start = seconds("2024-12-31T00:00:00");
    let reader = reader(start);
    for phrase in ["on December 31", "Tuesday"] {
        let at_the_start = read(&reader, phrase, start);
        assert_eq!(at_the_start, read(&reader, phrase, start + 1), "{phrase}");
        assert!(at_the_start.contains("ambiguous: true"), "{at_the_start}");
    }
}

/// The readings that the documentation of the query API lists.
#[test]
fn phrases_name_the_dates_the_documentation_says() {
    let now = QueryMoment(seconds("2025-01-15T10:30:00"));
    let columns = NlpColumnSpec {
        date_column: "date".into(),
        ..Default::default()
    };
    let reader = QueryReader::new(OnePassQueryBuilder::new, columns, now).unwrap();
    let filter = |phrase: &str| {
        let plan = reader.read(phrase, now).unwrap();
        let bound = super::super::query_plan::bind_one_pass_query(&plan, &reader.columns, None);
        bound.unwrap().synthesized_cel
    };
    let micros = |time: &str| seconds(time) * 1_000_000;
    for (phrase, from, to) in [
        ("today", "2025-01-15T00:00", "2025-01-16T00:00"),
        ("last week", "2025-01-06T00:00", "2025-01-13T00:00"),
        ("last Monday", "2025-01-06T00:00", "2025-01-07T00:00"),
        ("last month", "2024-12-01T00:00", "2025-01-01T00:00"),
        ("last 7 days", "2025-01-08T00:00", "2025-01-15T00:00"),
        ("past 3 months", "2024-10-15T00:00", "2025-01-15T00:00"),
        ("last 24 hours", "2025-01-14T10:30", "2025-01-15T10:30"),
        ("2 hours ago", "2025-01-15T08:30", "2025-01-15T09:30"),
        ("last March", "2024-03-01T00:00", "2024-04-01T00:00"),
        ("next Monday", "2025-01-20T00:00", "2025-01-21T00:00"),
        ("March 2024", "2024-03-01T00:00", "2024-04-01T00:00"),
    ] {
        let (from, to) = (micros(from), micros(to));
        let expected = format!("(date >= {from} && date < {to})");
        assert_eq!(filter(phrase), expected, "{phrase}");
    }
    let yesterday = micros("2025-01-14T00:00");
    assert_eq!(filter("since yesterday"), format!("date >= {yesterday}"));
    for unclear in [
        "in March",
        "on Monday",
        "on January 1",
        "Christmas",
        "Q3",
        "the 90s",
        "now",
    ] {
        assert_eq!(filter(unclear), "", "{unclear}");
    }
}

/// The analyzers of two days are kept, whichever way the clock goes.
#[test]
fn the_days_asked_for_last_are_kept() {
    let start = seconds("2024-12-31T00:00:00");
    let reader = reader(start);
    let of_day = |day: i64| {
        let date = date_time(QueryMoment(start + day * DAY)).unwrap().date();
        reader.of_day(date).unwrap()
    };
    let (today, tomorrow) = (of_day(0), of_day(1));
    assert!(Arc::ptr_eq(&today, &of_day(0)));
    assert!(Arc::ptr_eq(&tomorrow, &of_day(1)));
    of_day(2);
    assert!(!Arc::ptr_eq(&today, &of_day(0)));
    assert_eq!(reader.days().len(), KEPT_DAYS);
}

#[test]
fn a_moment_counts_whole_seconds_from_1970() {
    use std::time::Duration;
    let moment = |millis: i64| {
        let span = Duration::from_millis(millis.unsigned_abs());
        QueryMoment::from(match millis < 0 {
            true => UNIX_EPOCH - span,
            false => UNIX_EPOCH + span,
        })
    };
    assert_eq!(moment(0).0, 0);
    assert_eq!(moment(86_399_999).0, DAY - 1);
    assert_eq!(moment(-1_000).0, -1);
    let error = reader(0).read("today", QueryMoment(i64::MAX)).unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal, "{error}");
}
