//! Scores worked out here from the BM25 formula and counts read off the
//! texts, so that no answer of the engine is its own reference.

use super::*;
use pipestream_search::coordinator::{FlatLexicalQuery, FusedLexicalQuery};
use std::collections::BTreeMap;

const TITLE_WEIGHT: f64 = 2.0;

type Field = fn(u64) -> String;

fn holds(field: Field, row: u64, term: &str) -> bool {
    field(row).split(' ').any(|word| word == term)
}

fn rows() -> std::ops::Range<u64> {
    0..u64::from(ALL)
}

/// The BM25 score of "new york" on one field, for every row.
fn field_scores(field: Field) -> Vec<f64> {
    let (k1, b) = (1.2, 0.75);
    let count = f64::from(ALL);
    let length = |row| field(row).split(' ').count() as f64;
    let mean = rows().map(length).sum::<f64>() / count;
    let mut scores = vec![0.0; ALL as usize];
    for term in ["new", "york"] {
        let holding = rows().filter(|&row| holds(field, row, term)).count() as f64;
        let idf = (1.0 + (count - holding + 0.5) / (holding + 0.5)).ln();
        for row in rows() {
            let times = field(row).split(' ').filter(|word| *word == term).count() as f64;
            let norm = k1 * (1.0 - b + b * length(row) / mean);
            scores[row as usize] += idf * times * (k1 + 1.0) / (times + norm);
        }
    }
    scores
}

/// Every match of [`Route::Fields`] with half its year added, best first.
fn ranked() -> Vec<(u64, f64)> {
    let (bodies, titles) = (field_scores(body), field_scores(title));
    let mut ranked: Vec<(u64, f64)> = rows()
        .filter(|&row| {
            let term = |term| holds(body, row, term) || holds(title, row, term);
            term("new") || term("york")
        })
        .map(|row| {
            let sum = bodies[row as usize] + TITLE_WEIGHT * titles[row as usize];
            (row, sum + year(row).map_or(0.0, |year| WEIGHT * year))
        })
        .collect();
    ranked.sort_by(|a, b| (b.1 as f32).total_cmp(&(a.1 as f32)).then(a.0.cmp(&b.0)));
    ranked
}

/// How many of `rows` each court holds.
fn courts(rows: impl Iterator<Item = u64>) -> BTreeMap<String, u64> {
    let mut courts = BTreeMap::new();
    for row in rows {
        *courts.entry(court(row)).or_default() += 1;
    }
    courts
}

fn facets(answer: &Bm25SearchResponse) -> BTreeMap<String, u64> {
    let counts = answer.facets[0].counts.iter();
    counts
        .map(|count| (count.value.clone(), count.count))
        .collect()
}

/// The floor and k bound the hits; the counts stay those of every match.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staged_scores_follow_the_formula_under_a_floor_and_a_k() {
    let fleet = fleet().await;
    let ranked = ranked();
    let matched = courts(ranked.iter().map(|hit| hit.0));
    let floor = ranked[ranked.len() / 2].1 as f32 - 0.01;
    for (via, coordinator) in &fleet.coordinators {
        for (k, min_score) in [(ALL, 0.0), (4, 0.0), (ALL, floor), (3, floor)] {
            let request = Bm25SearchRequest {
                k,
                min_score,
                score_stages: add_year(),
                facet_fields: vec!["court".into()],
                ..Default::default()
            };
            let answer = search(coordinator, Route::Fields, request).await.unwrap();
            let above = ranked.iter().filter(|hit| hit.1 as f32 >= min_score);
            let want = Vec::from_iter(above.take(k as usize));
            let case = format!("{via}, k={k}, min_score={min_score}");
            assert_eq!(answer.hits.len(), want.len(), "{case}");
            for (hit, (row, score)) in answer.hits.iter().zip(want) {
                assert_eq!(hit.doc_id, *row, "{case}");
                let off = (f64::from(hit.score) - score).abs() / score;
                assert!(off < 1e-5, "{case}: row {row}, {} for {score}", hit.score);
            }
            assert_eq!(facets(&answer), matched, "{case}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phrase_counts_the_rows_whose_text_holds_it() {
    let fleet = fleet().await;
    let holding = |row: &u64| body(*row).contains("new york");
    let both = |row: &u64| holds(body, *row, "new") && holds(body, *row, "york");
    let want = courts(rows().filter(holding));
    assert_ne!(
        want,
        courts(rows().filter(both)),
        "words apart are no phrase"
    );
    let years = Vec::from_iter(rows().filter(holding).filter_map(year));
    for (via, coordinator) in &fleet.coordinators {
        let direct = !via.contains("relays");
        let request = Bm25SearchRequest {
            k: 2,
            facet_fields: vec!["court".into()],
            stats_fields: Vec::from_iter(direct.then(|| "year".to_string())),
            ..Default::default()
        };
        let answer = search(coordinator, Route::BigramPhrase, request).await;
        let answer = answer.unwrap();
        assert_eq!(facets(&answer), want, "{via}");
        if direct {
            assert_eq!(answer.stats[0].count, years.len() as u64, "{via}");
            assert_eq!(answer.stats[0].sum, years.iter().sum::<f64>(), "{via}");
        }
    }
}

/// These two library calls return hits and facets. They refuse to drop a
/// statistic without a word.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_faceted_library_call_refuses_the_statistics_it_cannot_return() {
    let nowhere = CoordinatorServiceImpl::new(vec!["http://127.0.0.1:1".into()])
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default());
    let year = || vec!["year".to_string()];
    for (stats_fields, cardinality_fields) in [(year(), vec![]), (vec![], year())] {
        let flat = Bm25SearchRequest {
            text: "new york".into(),
            analysis: Some(body_spec()),
            stats_fields,
            cardinality_fields,
            ..Default::default()
        };
        let fused = Bm25SearchRequest {
            analysis: None,
            fields: vec![QueryField {
                field: "body".into(),
                analysis: Some(body_spec()),
                weight: 1.0,
                ..Default::default()
            }],
            ..flat.clone()
        };
        let flat = FlatLexicalQuery::new(&flat, 3, &[], None).unwrap();
        let fused = FusedLexicalQuery::new(&fused, 3, &[], None).unwrap();
        for refused in [
            nowhere.fanout_bm25_context(flat).await.unwrap_err(),
            nowhere.fanout_bm25_fused_context(fused).await.unwrap_err(),
        ] {
            assert_eq!(refused.code(), Code::InvalidArgument, "{refused}");
            assert!(refused.message().contains("statistics or cardinality"));
        }
    }
}
