//! In-process `TermSuggest` latency with a contextual spellchecker: a
//! two-shard cluster on the turbo analysis backend, timed through the
//! public service. Ignored by default; run in release on a quiet host:
//!
//! `cargo test --release --test suggest_spellcheck_latency -- --ignored --nocapture`
//!
//! Per workload it prints the best mean of `REPETITIONS` runs, the per-call
//! minimum, p10 and p50, and a digest of the first response,
//! so two builds can be compared for both speed and identical answers.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::Instant;

use pipestream_search::analyzer::{body_spec, TURBO_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddDocumentsRequest, DocumentField, TermSuggestMode, TermSuggestRequest,
};
use tonic::Request;
use turbo_client::{QuerySpellchecker, SpellcheckConfig};

const DOCS_PER_SHARD: usize = 1200;
const WARMUP: usize = 20;
const ITERATIONS: usize = 200;
const REPETITIONS: usize = 5;

const WORDS: &[&str] = &[
    "supreme",
    "court",
    "courts",
    "county",
    "counsel",
    "council",
    "courtroom",
    "supra",
    "supremacy",
    "opinion",
    "review",
    "appeal",
    "appellate",
    "customs",
    "tariff",
    "tariffs",
    "custody",
    "custom",
    "trade",
    "duty",
    "ruling",
    "order",
    "motion",
    "brief",
];

/// A deterministic document: word picks from a fixed linear sequence.
fn doc(seed: usize) -> AddDocumentsRequest {
    let pick = |i: usize| WORDS[(seed * 31 + i * 17 + seed / 7) % WORDS.len()];
    let body: Vec<&str> = (0..12).map(pick).collect();
    let title: Vec<&str> = (12..15).map(pick).collect();
    let field = |name: &str, text: String| DocumentField {
        field: name.into(),
        text,
        analysis: Some(body_spec()),
    };
    AddDocumentsRequest {
        text: body.join(" "),
        analysis: Some(body_spec()),
        fields: vec![
            field("title", title.join(" ")),
            field("notes", format!("note {}", pick(3))),
        ],
        ..Default::default()
    }
}

async fn cluster() -> CoordinatorServiceImpl {
    let mut nodes = Vec::with_capacity(2);
    for shard in 0..2 {
        let config = NodeConfig {
            slot_offset: (shard * DOCS_PER_SHARD) as u64,
            analysis_addr: Some(TURBO_ANALYSIS_BACKEND.into()),
            bm25_fields: vec!["body".into(), "title".into(), "notes".into()],
            ..Default::default()
        };
        let node = Arc::new(NodeServiceImpl::new(None, config));
        let docs: Vec<_> = (0..DOCS_PER_SHARD)
            .map(|i| doc(shard * DOCS_PER_SHARD + i))
            .collect();
        NodeLink::local(Arc::clone(&node))
            .add_documents(tokio_stream::iter(docs))
            .await
            .unwrap();
        nodes.push(node);
    }
    let spell = Arc::new(QuerySpellchecker::from_documents(
        &[
            "supreme court opinion",
            "supreme court review",
            "supreme court appeal",
            "customs tariff",
            "customs tariff ruling",
        ],
        SpellcheckConfig::default(),
    ));
    CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
        .with_spellchecker(spell)
}

fn request(field: &str, text: &str, mode: TermSuggestMode) -> TermSuggestRequest {
    TermSuggestRequest {
        field: field.into(),
        text: text.into(),
        mode: mode as i32,
        max_edits: 2,
        prefix_length: 1,
        analysis: Some(body_spec()),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "latency measurement; run in release with --ignored on a quiet host"]
async fn term_suggest_spellcheck_latency() {
    let coord = cluster().await;
    let workloads = [
        (
            "supreme kort / body / Missing",
            request("body", "supreme kort", TermSuggestMode::Missing),
        ),
        (
            "supreme cort / body / Always",
            request("body", "supreme cort", TermSuggestMode::Always),
        ),
        (
            "kustoms tariff / title / Missing",
            request("title", "kustoms tariff", TermSuggestMode::Missing),
        ),
        (
            "supreme court / body / Missing",
            request("body", "supreme court", TermSuggestMode::Missing),
        ),
    ];
    for (label, req) in workloads {
        let first = SearchService::term_suggest(&coord, Request::new(req.clone()))
            .await
            .unwrap()
            .into_inner();
        let mut hasher = DefaultHasher::new();
        format!("{first:?}").hash(&mut hasher);
        for _ in 0..WARMUP {
            let _ = SearchService::term_suggest(&coord, Request::new(req.clone())).await;
        }
        let mut means = Vec::with_capacity(REPETITIONS);
        let mut calls = Vec::with_capacity(REPETITIONS * ITERATIONS);
        for _ in 0..REPETITIONS {
            let start = Instant::now();
            for _ in 0..ITERATIONS {
                let call = Instant::now();
                let reply = SearchService::term_suggest(&coord, Request::new(req.clone()))
                    .await
                    .unwrap()
                    .into_inner();
                calls.push(call.elapsed().as_nanos());
                assert_eq!(reply, first, "{label}: answers are stable across calls");
            }
            means.push(start.elapsed().as_nanos() / ITERATIONS as u128);
        }
        calls.sort_unstable();
        let at = |q: usize| calls[(calls.len() - 1) * q / 100];
        let best = means.iter().min().unwrap();
        println!(
            "{label}: best-of-{REPETITIONS} mean {best} ns; per call min {} p10 {} p50 {} ns; \
             response digest {:016x}",
            calls[0],
            at(10),
            at(50),
            hasher.finish()
        );
        for term in &first.terms {
            let cands: Vec<_> = term
                .candidates
                .iter()
                .map(|c| (c.term.as_str(), c.df, c.distance, c.shards))
                .collect();
            println!("    {} df={} {cands:?}", term.term, term.df);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "latency breakdown; run in release with --ignored"]
async fn spellcheck_phase_costs() {
    let spell = QuerySpellchecker::from_documents(
        &[
            "supreme court opinion",
            "supreme court review",
            "customs tariff",
        ],
        SpellcheckConfig::default(),
    );
    let spec = body_spec();
    let time = |label: &str, mut f: Box<dyn FnMut()>| {
        for _ in 0..200 {
            f();
        }
        let mut best = u128::MAX;
        for _ in 0..2000 {
            let t = Instant::now();
            f();
            best = best.min(t.elapsed().as_nanos());
        }
        println!("{label}: min {best} ns");
    };
    time(
        "spellcheck_query_edits(supreme kort)",
        Box::new(|| {
            let _ = pipestream_search::turbo_bridge::query_plan::spellcheck_query_edits(
                &spell,
                "supreme kort",
            );
        }),
    );
    for token in ["kort", "court", "supreme kort"] {
        let mut best = u128::MAX;
        for i in 0..2200 {
            let t = Instant::now();
            let _ = pipestream_search::analyzer::analyze_document(
                TURBO_ANALYSIS_BACKEND,
                token,
                Some(&spec),
            )
            .await
            .unwrap();
            if i >= 200 {
                best = best.min(t.elapsed().as_nanos());
            }
        }
        println!("analyze_document({token}): min {best} ns");
    }
    let mut best = u128::MAX;
    for i in 0..2200 {
        let t = Instant::now();
        let h = tokio::spawn(async { 1 });
        let _ = h.await;
        if i >= 200 {
            best = best.min(t.elapsed().as_nanos());
        }
    }
    println!("tokio spawn+join: min {best} ns");
}
