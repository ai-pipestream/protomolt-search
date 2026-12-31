//! A shard that cannot be reached: a WARN answer naming it when the request
//! accepts a partial answer, a failed query when it does not.

use super::*;
use common::in_process_node::after;
use pipestream_search::pb::{
    search_variant, QueryIssue, QueryIssueReason, QueryStage, QueryStatus, SearchVariant,
    SelectionQuery, VariantSearchRequest,
};

/// Nothing listens on port 1: a connection to it is refused at once.
const DEAD: &str = "http://127.0.0.1:1";

/// Nor on port 2.
const ALSO_DEAD: &str = "http://127.0.0.1:2";

/// The two-shard fleet alone, and the same two shards with a third address
/// that is dead: once under a coordinator that accepts partial answers
/// unless a request says otherwise, once under one that refuses them.
struct Fleets {
    whole: CoordinatorServiceImpl,
    lenient: CoordinatorServiceImpl,
    strict: CoordinatorServiceImpl,
    qvec: Vec<f32>,
    live: Vec<String>,
    _handles: Vec<ShardGuard>,
}

async fn fleets() -> Fleets {
    let nodes = start_fleet_nodes(false).await;
    let over = |addrs: Vec<String>| {
        CoordinatorServiceImpl::new(addrs)
            .with_bm25(Some(nodes.analysis.clone()), Default::default())
            .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
    };
    let mut with_dead = nodes.addrs.clone();
    with_dead.push(DEAD.into());
    Fleets {
        whole: over(nodes.addrs.clone()),
        lenient: over(with_dead.clone()).with_allow_partial_results(true),
        strict: over(with_dead),
        qvec: nodes.qvec,
        live: nodes.addrs,
        _handles: nodes.handles,
    }
}

fn routes(qvec: &[f32]) -> [(&'static str, SelectionQuery); 4] {
    [
        ("browse", cel_filter("f", "year >= 2")),
        ("dense", dense_leaf("vec", qvec)),
        ("lexical", lexical_leaf("lex", "zebra")),
        ("fp32", fp32_dense_leaf("vec", qvec)),
    ]
}

fn asking(selection: SelectionQuery, allow_partial_results: Option<bool>) -> QueryRequest {
    QueryRequest {
        k: 5,
        selection: Some(selection),
        allow_partial_results,
        ..Default::default()
    }
}

/// The dead shard, found unavailable when the query pinned its versions.
fn dead_shard(target: &str) -> QueryIssue {
    QueryIssue {
        reason: QueryIssueReason::ShardUnavailable as i32,
        stage: QueryStage::Admission as i32,
        shard: Some(2),
        target: target.into(),
        detail: String::new(),
        rows_retained: 0,
    }
}

/// A WARN answer that holds exactly `whole`'s rows, counts the dead shard
/// missing and names it with the error it gave.
fn assert_warns_of_the_dead_shard(name: &str, answer: &QueryResponse, whole: &QueryResponse) {
    assert_eq!(answer.status, QueryStatus::Warn as i32, "{name}");
    assert_eq!(rows(answer), rows(whole), "{name}: rows of the live shards");
    assert_eq!(answer.coverage, coverage(3, 2, 1), "{name}");
    assert_eq!(answer.issues.len(), 1, "{name}: {:?}", answer.issues);
    let mut issue = answer.issues[0].clone();
    assert!(!issue.detail.is_empty(), "{name}: the shard's own error");
    issue.detail.clear();
    assert_eq!(issue, dead_shard(DEAD), "{name}");
    assert!(answer.next_cursor.is_empty(), "{name}");
    assert!(
        answer.shard_stats.is_empty(),
        "{name}: stats were not asked"
    );
}

fn dense_coverage(answer: &QueryResponse) -> Option<i32> {
    answer
        .dense_execution
        .as_ref()
        .map(|receipt| receipt.coverage)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_shard_leaves_a_warn_answer_when_the_request_does_not_say() {
    let fleets = fleets().await;
    for (name, selection) in routes(&fleets.qvec) {
        let whole = query(&fleets.whole, asking(selection.clone(), None))
            .await
            .unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{name}");
        assert_eq!(whole.coverage, coverage(2, 2, 0), "{name}");
        assert!(whole.issues.is_empty(), "{name}");
        assert!(!whole.hits.is_empty(), "{name}");
        let unsaid = query(&fleets.lenient, asking(selection.clone(), None))
            .await
            .unwrap();
        assert_warns_of_the_dead_shard(name, &unsaid, &whole);
        // The exhaustive receipt certifies every admitted row of the whole
        // fleet, and nothing once a shard is missing.
        if name == "dense" {
            let certified = DenseCoverage::ExhaustiveCertified as i32;
            assert_eq!(dense_coverage(&whole), Some(certified));
            let candidates = DenseCoverage::CandidateSet as i32;
            assert_eq!(dense_coverage(&unsaid), Some(candidates));
        }
        let asked = query(&fleets.strict, asking(selection, Some(true)))
            .await
            .unwrap();
        assert_warns_of_the_dead_shard(name, &asked, &whole);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_dense_scan_warns_of_an_unreachable_shard_and_certifies_nothing() {
    let fleets = fleets().await;
    let request = || asking(dense_leaf("vec", &fleets.qvec), None);
    let whole = query(&fleets.whole.clone().with_stream_search(true), request())
        .await
        .unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    let certified = DenseCoverage::ExhaustiveCertified as i32;
    assert_eq!(dense_coverage(&whole), Some(certified));
    let streamed = query(&fleets.lenient.clone().with_stream_search(true), request())
        .await
        .unwrap();
    assert_warns_of_the_dead_shard("dense, streamed", &streamed, &whole);
    let candidates = DenseCoverage::CandidateSet as i32;
    assert_eq!(dense_coverage(&streamed), Some(candidates));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_that_refuses_a_partial_answer_fails_on_an_unreachable_shard() {
    let fleets = fleets().await;
    for (name, selection) in routes(&fleets.qvec) {
        for (coordinator, allow) in [(&fleets.lenient, Some(false)), (&fleets.strict, None)] {
            let error = query(coordinator, asking(selection.clone(), allow))
                .await
                .expect_err("no partial answer was accepted");
            assert_eq!(error.code(), tonic::Code::Unavailable, "{name}: {error}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_ends_warn_with_its_answer_or_failed_without_one() {
    let fleets = fleets().await;
    for (name, selection) in routes(&fleets.qvec) {
        let whole = query(&fleets.whole, asking(selection.clone(), None))
            .await
            .unwrap();
        let events = streamed_query(&fleets.lenient, Some(asking(selection.clone(), None))).await;
        let (revisions, completion) = stream_parts(&events);
        assert_eq!(completion.status, QueryStatus::Warn as i32, "{name}");
        assert_eq!(completion.error_code, 0, "{name}");
        assert!(completion.error_message.is_empty(), "{name}");
        assert!(completion.issues.is_empty(), "{name}: the answer has them");
        let answer = completion.response.as_ref().expect("a WARN answer");
        assert_warns_of_the_dead_shard(name, answer, &whole);
        let last = revisions.last().expect("a final revision");
        assert_eq!(
            QueryStreamPhase::try_from(last.phase).unwrap(),
            QueryStreamPhase::Final
        );
        assert_eq!(last.hits.len(), whole.hits.len(), "{name}");

        let events = streamed_query(&fleets.lenient, Some(asking(selection, Some(false)))).await;
        let (_, completion) = stream_parts(&events);
        assert_eq!(completion.status, QueryStatus::Failed as i32, "{name}");
        assert!(completion.response.is_none(), "{name}");
        assert_eq!(
            completion.error_code,
            tonic::Code::Unavailable as u32,
            "{name}"
        );
        assert_eq!(
            completion.issues,
            vec![QueryIssue {
                reason: QueryIssueReason::ShardUnavailable as i32,
                ..Default::default()
            }],
            "{name}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_stats_list_every_shard_asked_when_the_request_wants_them() {
    let fleets = fleets().await;
    let answer = query(
        &fleets.lenient,
        QueryRequest {
            include_shard_stats: true,
            ..asking(dense_leaf("vec", &fleets.qvec), None)
        },
    )
    .await
    .unwrap();
    let listed: Vec<_> = answer
        .shard_stats
        .iter()
        .map(|stats| {
            assert!(!stats.served_by_replica);
            (
                stats.shard,
                stats.stage,
                stats.status,
                stats.target.as_str(),
                stats.rows_received,
            )
        })
        .collect();
    let (dense, success) = (QueryStage::Dense as i32, QueryStatus::Success as i32);
    assert_eq!(
        listed,
        vec![
            (0, dense, success, fleets.live[0].as_str(), 4),
            (1, dense, success, fleets.live[1].as_str(), 4),
            (
                2,
                QueryStage::Admission as i32,
                QueryStatus::Failed as i32,
                DEAD,
                0
            ),
        ]
    );
}

/// Routes whose answers are exact sets, each with the start of the name it
/// executes under.
fn routes_that_need_every_shard(qvec: &[f32]) -> [(&'static str, SelectionQuery); 2] {
    let both_legs = vec![dense_leaf("vec", qvec), lexical_leaf("lex", "zebra")];
    let must = vec![
        lexical_leaf("body", "document"),
        cel_filter("adult", "year >= 1"),
    ];
    [
        ("boolean", boolean(must, Vec::new(), Vec::new(), 0, None)),
        (
            "hybrid_search:decomposed",
            composite(
                SelectionOperator::Or,
                both_legs,
                Some(selection_score_strategy::Strategy::Decomposed(
                    DecomposedScore::default(),
                )),
            ),
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_route_that_needs_every_shard_counts_each_one_and_fails_without_one() {
    let fleets = fleets().await;
    for (route, selection) in routes_that_need_every_shard(&fleets.qvec) {
        let whole = query(&fleets.whole, asking(selection.clone(), None))
            .await
            .unwrap();
        assert!(whole.executed.starts_with(route), "{}", whole.executed);
        assert_eq!(whole.status, QueryStatus::Success as i32, "{route}");
        assert_eq!(whole.coverage, coverage(2, 2, 0), "{route}");
        let error = query(&fleets.lenient, asking(selection, Some(true)))
            .await
            .expect_err("the route cannot answer without the dead shard");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{route}: {error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fleet_none_of_whose_shards_answers_fails_whatever_the_request_accepts() {
    let fleets = fleets().await;
    let nobody = CoordinatorServiceImpl::new(vec![DEAD.into(), ALSO_DEAD.into()])
        .with_allow_partial_results(true)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let request = asking(dense_leaf("vec", &fleets.qvec), Some(true));
    let error = query(&nobody, request.clone())
        .await
        .expect_err("no shard answered");
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(
        error
            .message()
            .contains("none of the 2 shards the query asked answered"),
        "{error}"
    );
    let events = streamed_query(&nobody, Some(request)).await;
    let (_, completion) = stream_parts(&events);
    assert_eq!(completion.status, QueryStatus::Failed as i32);
    assert!(completion.response.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shards_that_score_in_different_spaces_fail_whatever_the_request_accepts() {
    let nodes = start_fleet_nodes(false).await;
    // A third shard calibrated on other vectors scores in a space of its own.
    let mut odd = fleet_shard_spec(1, false, &nodes.analysis);
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(N_DOCS, DIM, 0x0DD5_ACE0));
    odd.backend = Some(pipestream_search::harness::embedded_backend_request(
        DIM, 4, &shift, &scale,
    ));
    odd.config.slot_offset = N_DOCS as u64;
    let (odd_addr, _odd_task) = start_shard(odd).await;
    let mut addrs = nodes.addrs.clone();
    addrs.push(odd_addr);
    let coordinator = CoordinatorServiceImpl::new(addrs)
        .with_allow_partial_results(true)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);

    let request = asking(dense_leaf("vec", &nodes.qvec), Some(true));
    let error = query(&coordinator, request.clone())
        .await
        .expect_err("rows of two score spaces do not merge");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("fingerprint"), "{error}");
    let events = streamed_query(&coordinator, Some(request)).await;
    let (_, completion) = stream_parts(&events);
    assert_eq!(completion.status, QueryStatus::Failed as i32);
    assert!(completion.response.is_none());
    assert_eq!(
        completion.issues,
        vec![QueryIssue {
            reason: QueryIssueReason::IntegrityError as i32,
            ..Default::default()
        }]
    );
}

#[tokio::test(start_paused = true)]
async fn a_membership_read_waits_for_a_shard_no_longer_than_the_shard_timeout() {
    use pipestream_search::coordinator::{FanoutLimits, RequestFilters};
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_limits(FanoutLimits {
        shard_timeout: std::time::Duration::from_millis(SHARD_TIMEOUT_MS.into()),
        ..Default::default()
    });
    let everything = RequestFilters::default();
    let reads = [
        ("ResolveFilterBitmap", "filter membership"),
        ("ResolveLexicalBitmap", "lexical membership"),
        ("ResolveVectorBitmap", "vector membership"),
    ];
    for (rpc, what) in reads {
        let read = || async {
            let members = match rpc {
                "ResolveFilterBitmap" => coordinator.filter_membership(&everything).await,
                "ResolveLexicalBitmap" => coordinator.lexical_membership("zebra", None).await,
                _ => {
                    coordinator
                        .vector_membership("vector", pipestream_search::harness::TEST_MODEL)
                        .await
                }
            };
            members.map(|_| ())
        };
        after(0, read())
            .await
            .unwrap_or_else(|error| panic!("{what}: {error}"));
        fleet.faults.hang(rpc);
        let silent = after(SHARD_TIMEOUT_MS, read()).await;
        fleet.faults.heal();
        let error = silent.expect_err("shard 1 did not answer");
        assert_eq!(
            error.code(),
            tonic::Code::DeadlineExceeded,
            "{what}: {error}"
        );
        let waited = format!("{what} exceeded the shard timeout");
        assert!(error.message().contains(&waited), "{what}: {error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_variant_comparison_needs_every_shard_whatever_its_arms_accept() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    let lexical = Bm25SearchRequest {
        text: "zebra".into(),
        k: 8,
        allow_partial_results: Some(true),
        ..Default::default()
    };
    let hybrid = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "zebra".into(),
        vector: fleet.qvec.clone(),
        k: 8,
        legs: Some(HybridLegOptions {
            fusion_mode: FusionMode::GlobalRank as i32,
            leg_k: 8,
            ..Default::default()
        }),
        allow_partial_results: Some(true),
        ..Default::default()
    };
    let compare = |query: search_variant::Query| {
        let arm = |label: &str| SearchVariant {
            label: label.into(),
            query: Some(query.clone()),
        };
        VariantSearchRequest {
            variants: vec![arm("a"), arm("b")],
            k: 8,
            ..Default::default()
        }
    };
    fleet.faults.take_down(tonic::Code::Unavailable);
    let alone = [
        coordinator
            .bm25_search(Request::new(lexical.clone()))
            .await
            .map(|r| r.into_inner().status),
        coordinator
            .hybrid_search(Request::new(hybrid.clone()))
            .await
            .map(|r| r.into_inner().status),
    ];
    let compared = [
        coordinator
            .variant_search(Request::new(compare(search_variant::Query::Bm25(lexical))))
            .await,
        coordinator
            .variant_search(Request::new(compare(search_variant::Query::Hybrid(hybrid))))
            .await,
    ];
    fleet.faults.heal();
    for ((arm, alone), compared) in ["BM25", "hybrid"].into_iter().zip(alone).zip(compared) {
        assert_eq!(
            alone.unwrap(),
            QueryStatus::Warn as i32,
            "a {arm} arm on its own"
        );
        let error = compared.expect_err("a comparison over part of the fleet");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{arm}: {error}");
    }
}

/// The check of a vector search against what each shard holds waits for a
/// silent shard no longer than the shard timeout: for a search that sets its
/// own controls, and for a query.
#[tokio::test(start_paused = true)]
async fn the_check_of_a_dense_search_waits_for_a_shard_no_longer_than_the_shard_timeout() {
    let fleet = FaultyFleet::start().await;
    let raw = |partial: bool| SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        floor_prune: Some(false),
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        allow_partial_results: Some(partial),
        ..Default::default()
    };
    for (coordinator, replicated) in [(fleet.coordinator(), false), (fleet.replicated(), true)] {
        fleet.faults.hang("GetVectorBackend");
        let answer = coordinator.search(Request::new(raw(true)));
        let answer = after(SHARD_TIMEOUT_MS, answer).await;
        let refused = coordinator.search(Request::new(raw(false)));
        let refused = after(SHARD_TIMEOUT_MS, refused).await;
        let request = QueryRequest {
            k: 8,
            selection: Some(dense_leaf("vec", &fleet.qvec)),
            shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
            allow_partial_results: Some(false),
            ..Default::default()
        };
        let asked = query(&coordinator, request);
        let asked = after(SHARD_TIMEOUT_MS, asked).await;
        fleet.faults.heal();
        let answer = answer.unwrap().into_inner();
        // With a replica each of them starts over there, once the shard timeout is over.
        let reason = match replicated {
            true => QueryIssueReason::StartedOver,
            false => QueryIssueReason::ShardTimeout,
        };
        let told = |issue: &QueryIssue| issue.reason() == reason && issue.shard == Some(1);
        assert!(answer.issues.iter().any(told), "{:?}", answer.issues);
        match refused {
            Ok(answer) => {
                assert!(replicated && answer.into_inner().coverage == coverage(2, 2, 0));
            }
            Err(error) => {
                assert!(!replicated, "{error}");
                assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
            }
        }
        match asked {
            Ok(answer) => assert!(replicated && answer.coverage == coverage(2, 2, 0)),
            Err(error) => {
                assert!(!replicated, "{error}");
                assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
            }
        }
    }
}
