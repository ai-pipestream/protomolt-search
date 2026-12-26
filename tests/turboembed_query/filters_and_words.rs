//! Which documents a query returns through the one-pass analyzer: those of
//! the interval a date phrase names, and those with the words left over.

use super::*;

/// Seconds since the epoch, in order: the last second of 2023, the first of
/// 2024, the last of February, the first of March 1, 15:00:00 and 15:00:01
/// that day, the first second of March 2, the last of March, the first of
/// April and the first of 2025.
const DATES: [i64; 10] = [
    1_704_067_199,
    1_704_067_200,
    1_709_251_199,
    1_709_251_200,
    1_709_305_200,
    1_709_305_201,
    1_709_337_600,
    1_711_929_599,
    1_711_929_600,
    1_735_689_600,
];

/// [`coordinator_on`] the in-process backend.
async fn coordinator(columns: NlpColumnSpec, docs: Vec<(String, i64)>) -> CoordinatorServiceImpl {
    coordinator_on(TURBO_ANALYSIS_BACKEND, columns, docs).await
}

/// A coordinator with the one-pass analyzer over one shard that holds
/// `docs`: a text and the second its date column holds. Both analyze text
/// on `backend`.
async fn coordinator_on(
    backend: &str,
    columns: NlpColumnSpec,
    docs: Vec<(String, i64)>,
) -> CoordinatorServiceImpl {
    let config = NodeConfig {
        analysis_addr: Some(backend.to_string()),
        ..nlp_node_config(0)
    };
    let node = Arc::new(NodeServiceImpl::new(None, config));
    let mut link = NodeLink::local(Arc::clone(&node));
    link.add_documents(tokio_stream::iter(docs.into_iter().map(
        |(text, seconds)| AddDocumentsRequest {
            text,
            analysis: Some(body_spec()),
            integers: vec![IntegerValue {
                field: "doc_date".into(),
                value: seconds * 1_000_000,
            }],
            ..Default::default()
        },
    )))
    .await
    .unwrap();
    CoordinatorServiceImpl::with_local_nodes(vec![node])
        .with_bm25(Some(backend.to_string()), Default::default())
        .with_one_pass_query(OnePassQueryBuilder::new, columns)
        .unwrap()
}

async fn found(coordinator: &CoordinatorServiceImpl, text: &str) -> Vec<u64> {
    let response = lexical_query(coordinator, text, Vec::new()).await;
    response.hits.iter().map(|hit| hit.doc_id).collect()
}

/// The documents differ in nothing but their date, and their ids follow it,
/// so each phrase names a run of ids.
#[tokio::test]
async fn a_date_phrase_returns_the_documents_of_its_interval() {
    let docs = DATES.map(|seconds| ("product recalls".to_string(), seconds));
    let columns = NlpColumnSpec {
        date_column: "doc_date".into(),
        ..Default::default()
    };
    let coordinator = coordinator(columns, docs.to_vec()).await;
    for (phrase, expected) in [
        ("before 2024-03-01", 0..3),
        ("until 2024-03-01", 0..6),
        ("by 2024-03-01", 0..6),
        ("not later than 2024-03-01", 0..6),
        ("before March 2024", 0..3),
        ("until March 2024", 0..8),
        ("til March 2024", 0..8),
        ("until the end of March 2024", 0..8),
        ("til the end of March 2024", 0..8),
        ("before 2024", 0..1),
        ("before 3pm on 2024-03-01", 0..4),
        ("2024-03-01T15:00:00Z or earlier", 0..5),
        ("after 2024-03-01T15:00:00Z", 5..10),
        ("after 2024-03-01T17:00:00+02:00", 5..10),
        ("after 2024-03-01", 6..10),
        ("after 2024", 9..10),
        ("since 2024-03-01", 3..10),
        ("not before March 2024", 3..10),
        ("on 2024-03-01", 3..6),
        ("in March 2024", 3..8),
        ("in 2024", 1..9),
        ("from 2024-03-01 to 1.5 days after 2024-03-01", 3..7),
        ("2024-03-01 through 1.5 days after 2024-03-01", 3..7),
        ("de 2024-03-01 a 1,5 días después de 2024-03-01", 3..7),
        ("from 0.5 days after 2024-02-29 to 2024-03-02", 2..7),
        (
            "from 0.5 days after 2024-02-29 to the start of 2024-03-02",
            2..6,
        ),
    ] {
        let mut ids = found(&coordinator, &format!("recalls {phrase}")).await;
        ids.sort_unstable();
        assert_eq!(ids, expected.collect::<Vec<_>>(), "recalls {phrase}");
    }
}

/// A document per phrase, and one with none of them. The analyzer reads a
/// filter in each of the first five phrases, but there is no column to
/// filter on, or no interval in the date. The last two it would split at
/// the punctuation the index keeps.
#[tokio::test]
async fn words_no_filter_stands_for_are_searched() {
    let phrases = [
        "for 3 days",
        "in Berlin",
        "over $5000",
        "before 2024",
        "under 25 kg",
        "by AT&T",
        "of C++ kits",
    ];
    let mut docs = vec![("recalls and more recalls".to_string(), DATES[0])];
    docs.extend(phrases.map(|phrase| (format!("recalls {phrase}"), DATES[0])));
    let with_dates = NlpColumnSpec {
        date_column: "doc_date".into(),
        ..Default::default()
    };
    let without_columns = coordinator(NlpColumnSpec::default(), docs.clone()).await;
    for (id, phrase) in (1..).zip(phrases) {
        let ids = found(&without_columns, &format!("recalls {phrase}")).await;
        assert_eq!((ids[0], ids.len()), (id, docs.len()), "recalls {phrase}");
    }
    let ids = found(&coordinator(with_dates, docs).await, "recalls for 3 days").await;
    assert_eq!(ids[0], 1);
}

/// A date that the words beside it turn into something else filters nothing:
/// every document has "recalls", so every one is returned.
#[tokio::test]
async fn a_date_that_its_neighbours_turn_leaves_no_document_out() {
    let docs = DATES.map(|seconds| ("product recalls".to_string(), seconds));
    let columns = NlpColumnSpec {
        date_column: "doc_date".into(),
        ..Default::default()
    };
    let coordinator = coordinator(columns, docs.to_vec()).await;
    for phrase in [
        "not in 2024",
        "except in March 2024",
        "before 2024 or after 2024",
        "2024-03-01..2024-03-05",
        "2023, 2025",
    ] {
        let ids = found(&coordinator, &format!("recalls {phrase}")).await;
        assert_eq!(ids.len(), DATES.len(), "recalls {phrase}");
    }
}

/// A time of day names no instant without a day, so it filters no date and
/// its words are searched: every document is returned, the one with the
/// words first. With a day it filters, and the time counts.
#[tokio::test]
async fn a_time_of_day_without_a_day_is_searched() {
    let phrases = [
        "at 3pm",
        "before 3pm",
        "after 15:00",
        "from 5 to 6pm",
        "in the morning",
        "a las 9 por la mañana",
    ];
    let mut docs = vec![("recalls and more recalls".to_string(), DATES[0])];
    docs.extend(phrases.map(|phrase| (format!("recalls {phrase}"), DATES[4])));
    let columns = NlpColumnSpec {
        date_column: "doc_date".into(),
        ..Default::default()
    };
    let coordinator = coordinator(columns, docs.clone()).await;
    for (id, phrase) in (1..).zip(phrases) {
        let ids = found(&coordinator, &format!("recalls {phrase}")).await;
        assert_eq!((ids[0], ids.len()), (id, docs.len()), "recalls {phrase}");
    }
    let ids = found(&coordinator, "recalls before 3pm on 2024-03-01").await;
    assert_eq!(ids, [0]);
}

/// The words left over are searched as the configured backend analyzes
/// them, because that is what the index holds: the sidecar here stems
/// "outages" to "outage", and the in-process analysis to "outag".
#[tokio::test]
async fn words_left_over_are_analyzed_where_the_index_was() {
    let (sidecar, _serving) =
        pipestream_search::harness::mock_analysis::start_mock_analysis().await;
    let docs = ["outages", "outag", "kits before 2024"];
    let docs = docs.map(|text| (text.to_string(), DATES[0]));
    let columns = NlpColumnSpec {
        date_column: "doc_date".into(),
        ..Default::default()
    };
    let coordinator = coordinator_on(&sidecar, columns, docs.to_vec()).await;
    let text = "outages before 2024";
    assert_eq!(found(&coordinator, text).await, [0]);

    let by_date = QuerySort {
        column: "doc_date".into(),
        ..Default::default()
    };
    let sorted = lexical_query(&coordinator, text, vec![by_date]).await;
    let ids: Vec<_> = sorted.hits.iter().map(|hit| hit.doc_id).collect();
    assert_eq!(ids, [0]);
}
