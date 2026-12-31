//! The clustered vector backend knows every row of a shard that has started
//! again, also those the shard is still bringing back.

use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::pb::{BackendRows, DenseExecutionMode, DensePrecisionRequest};

use super::*;

/// The vector of the row that the stop kept without one.
fn last_vector(fleet: &Restarted) -> Vec<f32> {
    fleet.qvec.iter().map(|value| -value).collect()
}

/// A coordinator over `shards` whose backend holds the vectors of both kept
/// rows too. The first is the query vector's own, so it is among the best of
/// every search. The backend's record has the rows the shards have sealed by
/// now, so those two only once they are back and sealed.
async fn clustered(fleet: &Restarted, shards: Vec<String>) -> CoordinatorServiceImpl {
    let mut corpus = fleet_corpus();
    corpus.extend_from_slice(&fleet.qvec);
    corpus.extend(last_vector(fleet));
    let service = clustered_loss::clustered_service_of(&corpus).await;
    let built_from = recorded(fleet).await;
    fleet.over(shards).with_clustered_turbovec(
        ClusteredTurboVecBackend::in_process(service),
        "vector",
        pipestream_search::harness::embedding(TEST_MODEL, DIM),
        built_from,
    )
}

/// What the shards have sealed. A flush of the second one would bring its
/// rows back.
async fn recorded(fleet: &Restarted) -> BackendRows {
    let mut shards = Vec::new();
    for addr in &fleet.addrs {
        let mut shard = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let health = shard.health(HealthRequest {}).await.unwrap().into_inner();
        shards.push(health.sealed_rows.unwrap());
    }
    BackendRows { shards }
}

/// Bring the late rows back, with the vector the last one lacks, and seal
/// them, so that a backend can be built from them.
async fn seal_the_late_rows(fleet: &Restarted) {
    fleet.bring_back().await;
    let mut shard = NodeServiceClient::connect(fleet.addrs[1].clone())
        .await
        .unwrap();
    let last = AddVectorsRequest::vectors_only(
        last_vector(fleet),
        DIM as u32,
        pipestream_search::harness::TEST_MODEL,
    );
    pipestream_search::harness::add_vectors(&shard, tokio_stream::iter([last]))
        .await
        .unwrap();
    shard.flush(FlushRequest {}).await.unwrap();
}

/// Whether the backend serves `route` of [`ask_all`], behind a relay or not. It
/// certifies no exhaustive scan of its codes, and a relay serves no two-level
/// fusion.
fn serves(route: &str, relayed: bool) -> bool {
    let certifies = route.ends_with("dense") || route.ends_with("fused");
    let certifies = certifies || route.contains("dense,") || route.contains("fused,");
    !certifies && !(relayed && route.contains("TwoLevel"))
}

/// The routes of [`ask_all`] that the backend serves, and those that read
/// parents or FP32 rows of the shards.
async fn ask_the_backend(
    fleet: &CoordinatorServiceImpl,
    qvec: &[f32],
    partial: Option<bool>,
    relayed: bool,
) -> Vec<(String, Result<Said, Status>)> {
    let mut said = ask_all(fleet, qvec, partial).await;
    said.retain(|(route, _)| serves(route, relayed));
    for filter in ["", "year >= 0"] {
        let grouped = SearchRequest {
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            vector: qvec.to_vec(),
            k: 10,
            filter: filter.into(),
            collapse_parents: true,
            allow_partial_results: partial,
            ..Default::default()
        };
        let answer = fleet.search(Request::new(grouped)).await;
        let answer = answer.map(|answer| answer.into_inner().into());
        said.push((format!("grouped Search {filter:?}"), answer));
    }
    let dense = |mode: DenseExecutionMode, precision: DensePrecisionRequest| {
        common::dense_selection("vec", qvec.to_vec(), mode as i32, precision as i32)
    };
    let quantized = || dense(DenseExecutionMode::Balanced, DensePrecisionRequest::Auto);
    let rrf = selection_score_strategy::Strategy::Rrf(RrfScore::default());
    let both = vec![quantized(), lexical_leaf("lex", "zebra")];
    for (shape, selection) in [
        ("balanced", quantized()),
        ("both", composite(SelectionOperator::Or, both, Some(rrf))),
        (
            "exhaustive fp32",
            dense(DenseExecutionMode::Exhaustive, DensePrecisionRequest::Fp32),
        ),
    ] {
        let request = QueryRequest {
            allow_partial_results: partial,
            k: 10,
            selection: Some(selection),
            ..Default::default()
        };
        let answer = query(fleet, request).await.map(Said::from);
        said.push((shape.into(), answer));
    }
    said
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_the_backend_knows_and_the_shard_does_not_yet_is_no_deleted_one() {
    let fleet = Restarted::start("coming_back_clustered").await;
    let (relay, _, _relay) = start_relay(vec![fleet.addrs[1].clone()]).await;
    let far = vec![fleet.addrs[0].clone(), relay];
    let fleets = [(fleet.addrs.clone(), false), (far, true)];
    for (shards, far) in fleets.clone() {
        let coordinator = &clustered(&fleet, shards).await;
        for (route, answer) in ask_the_backend(coordinator, &fleet.qvec, None, far).await {
            let said = answer.unwrap_or_else(|error| panic!("{route}: {error}"));
            let asked = said.issues.first().map_or("", |issue| &issue.target);
            assert_says_so(&route, &said, asked);
            assert_eq!(said.coverage, counted(2, 1, 1), "{route}");
        }
        for (route, answer) in ask_the_backend(coordinator, &fleet.qvec, Some(false), far).await {
            assert_refused(&route, &answer.expect_err(&route));
        }
    }
    seal_the_late_rows(&fleet).await;
    for (shards, far) in fleets {
        let coordinator = &clustered(&fleet, shards).await;
        for (route, answer) in ask_the_backend(coordinator, &fleet.qvec, Some(false), far).await {
            let said = answer.unwrap_or_else(|error| panic!("{route}: {error}"));
            assert_eq!(said.status, QueryStatus::Success as i32, "{route}");
            assert_eq!(said.coverage, counted(2, 2, 0), "{route}");
            let back = said.rows.iter().any(|row| *row >= N_DOCS as u64);
            assert!(back, "{route}: {:?}", said.rows);
        }
    }
}

/// The provider hands out the late row, and the shard does not know its
/// parent. A collapse without that row has every other one, in their order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collapse_does_not_take_a_late_row_for_a_deleted_one() {
    let fleet = Restarted::start("coming_back_collapse").await;
    let direct = fleet.addrs[1].clone();
    let (relay, _, _relay) = start_relay(vec![direct.clone()]).await;
    let mut fleets = Vec::new();
    for shard in [direct, relay] {
        fleets.push((shard.clone(), vec![fleet.addrs[0].clone(), shard]));
    }
    let request = |partial| SearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: fleet.qvec.clone(),
        k: N_DOCS as u32 + 2,
        collapse_parents: true,
        allow_partial_results: Some(partial),
        ..Default::default()
    };
    let mut asked = Vec::new();
    for (shard, shards) in &fleets {
        let coordinator = clustered(&fleet, shards.clone()).await;
        let partial = coordinator.search(Request::new(request(true))).await;
        let strict = coordinator.search(Request::new(request(false))).await;
        asked.push((shard, partial, strict));
    }
    seal_the_late_rows(&fleet).await;
    let mut whole = Vec::new();
    for (_, shards) in &fleets {
        let coordinator = clustered(&fleet, shards.clone()).await;
        let answer = coordinator.search(Request::new(request(false))).await;
        whole.push(Said::from(answer.unwrap().into_inner()));
    }
    let late = N_DOCS as u64;
    for ((shard, partial, strict), whole) in asked.into_iter().zip(whole) {
        assert_eq!(whole.status, QueryStatus::Success as i32);
        assert!(whole.rows.contains(&late));
        let mut there = whole.rows;
        there.retain(|row| *row < late);
        let partial = Said::from(partial.unwrap().into_inner());
        assert_says_so("Search", &partial, shard);
        assert_eq!(partial.rows, there);
        assert_refused("Search", &strict.map(drop).unwrap_err());
    }
}
