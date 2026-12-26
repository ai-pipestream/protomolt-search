//! A shard lost under the clustered vector provider, which answers for
//! every shard before any shard is asked, and whose labels the coordinator
//! maps to shards from what every shard says of itself.

use super::*;
use common::in_process_node::timed_out;
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::pb::QueryStatus;
use std::time::Duration;
use turbovec_grpc::{
    CoordinatorService, Index, IndexStore, NodeTable, ShardConfig, TurboVecService,
};

/// A shard timeout that only a shard that says nothing runs out, and a
/// quarter of the time the query has. The provider is behind a socket, so
/// its part of a query takes real time.
const LONG_SHARD_TIMEOUT: Duration = Duration::from_secs(30);

/// The fleet's whole corpus behind one clustered provider, labelled by
/// document id.
pub(crate) async fn clustered_service() -> CoordinatorService {
    let corpus = fleet_corpus();
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let mut index = turbovec::TurboQuantIndex::from_parts(
        Some(DIM),
        4,
        0,
        Vec::new(),
        Vec::new(),
        shift,
        scale,
    )
    .unwrap();
    index.add_2d(&corpus, DIM).unwrap();
    index.prepare();
    let store = IndexStore::new();
    let labels = (0..N_DOCS as u64).collect();
    let index_id = store.insert_labelled(Index::Positional(index), labels);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(TurboVecService::new(store).into_query_server())
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let table = NodeTable::new(vec![ShardConfig::with_index(address, index_id)]);
    CoordinatorService::new(table)
}

async fn clustered_backend() -> ClusteredTurboVecBackend {
    ClusteredTurboVecBackend::in_process(clustered_service().await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lost_under_a_clustered_provider_is_missing_from_both_hybrid_legs() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_clustered_turbovec(
        clustered_backend().await,
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
    );
    // The query vector is a shard 1 document's own, so the vector leg
    // ranks that shard's rows first.
    let corpus = fleet_corpus();
    let vector = corpus[SHARD_DOCS * DIM..(SHARD_DOCS + 1) * DIM].to_vec();
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        let request = HybridSearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            text: "zebra".into(),
            vector: vector.clone(),
            k: 8,
            legs: Some(HybridLegOptions {
                fusion_mode: mode as i32,
                leg_k: 8,
                ..Default::default()
            }),
            ..Default::default()
        };
        let ask = || async {
            coordinator
                .hybrid_search(Request::new(request.clone()))
                .await
                .map(|response| response.into_inner())
        };
        let whole = ask().await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{mode:?}");
        assert_eq!(whole.hits[0].doc_id, SHARD_DOCS as u64, "{mode:?}");

        fleet.faults.refuse("ShardLegs", tonic::Code::Unavailable);
        let partial = ask().await.unwrap();
        fleet.faults.heal();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{mode:?}");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "{mode:?}");
        let rows: Vec<u64> = partial.hits.iter().map(|hit| hit.doc_id).collect();
        assert!(!rows.is_empty(), "{mode:?}: shard 0 still answers");
        assert!(
            rows.iter().all(|id| *id < SHARD_DOCS as u64),
            "{mode:?}: rows of the lost shard {rows:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_query_under_a_clustered_provider_fails_once_a_shard_is_lost() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_clustered_turbovec(
        clustered_backend().await,
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
    );
    let balanced = DenseExecutionMode::Balanced as i32;
    let selection = common::dense_selection("vec", fleet.qvec.clone(), balanced, 0);
    let request = QueryRequest {
        k: N_DOCS as u32,
        selection: Some(selection),
        ..Default::default()
    };
    let whole = query(&coordinator, request.clone()).await.unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    assert_eq!(whole.coverage, coverage(2, 2, 0));
    let of_shard_1 = |(id, _): &(u64, u32)| *id >= SHARD_DOCS as u64;
    assert!(rows(&whole).iter().any(of_shard_1), "{:?}", rows(&whole));

    // The request goes on without shard 1 from its first read, and the
    // provider's index would still answer with that shard's rows.
    let down = tonic::Code::Unavailable;
    fleet.faults.take_down(down);
    let error = query(&coordinator, request)
        .await
        .expect_err("the index holds the rows of the lost shard");
    fleet.faults.heal();
    assert_eq!(error.code(), down, "{error}");
    let needs = "the clustered vector backend needs every shard, and shard 1";
    assert!(error.message().contains(needs), "{error}");
}

#[tokio::test]
async fn a_clustered_hybrid_fails_when_a_shard_does_not_give_its_label_range() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_clustered_turbovec(
        clustered_backend().await,
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
    );
    let global_rank = HybridLegOptions {
        fusion_mode: FusionMode::GlobalRank as i32,
        leg_k: 8,
        ..Default::default()
    };
    // A request that names no fusion runs the cascade; one that names
    // GLOBAL_RANK fuses the raw legs of every shard.
    // The cascade asks the provider first, and so reads the count of deleted
    // rows before the label ranges.
    for (route, legs, read) in [
        ("cascade", None, "the deleted-row count"),
        ("global rank", Some(global_rank), "the label range"),
    ] {
        let request = HybridSearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            text: "zebra".into(),
            vector: fleet.qvec.clone(),
            k: 8,
            legs,
            shard_timeout_ms: Some(LONG_SHARD_TIMEOUT.as_millis() as u32),
            ..Default::default()
        };
        let ask = || async {
            coordinator
                .hybrid_search(Request::new(request.clone()))
                .await
                .map(|response| response.into_inner())
        };
        let whole = ask().await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{route}");

        // The label ranges come from every shard, so a shard that is silent
        // about its own costs the query one shard timeout, not all its time.
        fleet.faults.hang("Health");
        let next = fleet.faults.calls("Health") + 1;
        let asked = fleet.faults.wait_for_calls("Health", next);
        let silent = timed_out(LONG_SHARD_TIMEOUT, asked, ask()).await;
        fleet.faults.heal();
        let silent = silent.expect_err("shard 1 gave no label range");
        assert_eq!(silent.code(), tonic::Code::DeadlineExceeded, "{silent}");
        let waited = format!("{read} of shard 1 exceeded the shard timeout");
        assert!(silent.message().contains(&waited), "{route}: {silent}");

        // A shard that is down refuses that read like every other call.
        fleet.faults.take_down(tonic::Code::Unavailable);
        let down = ask().await.expect_err("shard 1 gave no label range");
        fleet.faults.heal();
        assert_eq!(down.code(), tonic::Code::Unavailable, "{route}: {down}");
        let refused = "Health refused by the test";
        assert!(down.message().contains(refused), "{route}: {down}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clustered_provider_answers_only_for_the_field_it_was_configured_as() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_clustered_turbovec(
        clustered_backend().await,
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
    );
    let global_rank = HybridLegOptions {
        fusion_mode: FusionMode::GlobalRank as i32,
        leg_k: 8,
        ..Default::default()
    };
    for (field, code) in [
        ("", tonic::Code::InvalidArgument),
        ("embedding", tonic::Code::FailedPrecondition),
    ] {
        let search = coordinator
            .search(Request::new(SearchRequest {
                field: field.into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector: fleet.qvec.clone(),
                k: 4,
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(search.code(), code, "search {field:?}: {search}");
        // The cascade a request without a fusion runs, and the raw legs.
        for legs in [None, Some(global_rank)] {
            let hybrid = coordinator
                .hybrid_search(Request::new(HybridSearchRequest {
                    field: field.into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                    text: "zebra".into(),
                    vector: fleet.qvec.clone(),
                    k: 4,
                    legs,
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(hybrid.code(), code, "hybrid {field:?} {legs:?}: {hybrid}");
        }
        let balanced = DenseExecutionMode::Balanced as i32;
        let boosted = QueryRequest {
            k: 4,
            selection: Some(common::dense_selection(
                "vec",
                fleet.qvec.clone(),
                balanced,
                0,
            )),
            boosts: vec![common::dense_boost("boost", field, fleet.qvec.clone(), 0)],
            ..Default::default()
        };
        let boost = query(&coordinator, boosted).await.unwrap_err();
        assert_eq!(boost.code(), code, "boost {field:?}: {boost}");
    }
}
