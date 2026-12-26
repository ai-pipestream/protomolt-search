//! A shard lost under the clustered vector provider, which answers for
//! every shard before any shard is asked, and whose labels the coordinator
//! maps to shards from what every shard says of itself.

use super::*;
use common::in_process_node::timed_out;
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::pb::{HybridSearchResponse, QueryStatus};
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
    clustered_service_of(&fleet_corpus()).await
}

/// The rows of `corpus` behind one clustered provider, labelled by their
/// place in it.
pub(crate) async fn clustered_service_of(corpus: &[f32]) -> CoordinatorService {
    let (shift, scale) = fit_calibration(DIM, 4, corpus);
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
    index.add_2d(corpus, DIM).unwrap();
    index.prepare();
    let store = IndexStore::new();
    let labels = (0..(corpus.len() / DIM) as u64).collect();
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

pub(crate) async fn clustered_backend() -> ClusteredTurboVecBackend {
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

/// The provider's index still holds the rows of a lost shard. A request that
/// accepts a partial answer gets the other shard's rows, as over the shards'
/// own vectors; a strict one fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_query_under_a_clustered_provider_leaves_a_lost_shard_out() {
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

    let down = tonic::Code::Unavailable;
    fleet.faults.take_down(down);
    let partial = query(&coordinator, request.clone()).await.unwrap();
    let embedded = query(&fleet.coordinator(), request.clone()).await.unwrap();
    let strict = QueryRequest {
        allow_partial_results: Some(false),
        ..request
    };
    let refused = query(&coordinator, strict).await.unwrap_err();
    fleet.faults.heal();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(partial.coverage, coverage(2, 1, 1));
    assert_eq!(rows(&partial).len(), SHARD_DOCS);
    assert_eq!(rows(&partial), rows(&embedded));
    assert_eq!(refused.code(), down, "{refused}");
}

/// Each of the reads that come before the provider's own, on a shard that
/// fails it. `Search` has no earlier read that could have lost the shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clustered_search_goes_on_without_a_shard_that_fails_its_reads() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_clustered_turbovec(
        clustered_backend().await,
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
    );
    let down = tonic::Code::Unavailable;
    for (rpc, filter) in [("Health", ""), ("ResolveFilterBitmap", "year >= 0")] {
        for collapse_parents in [false, true] {
            let what = format!("{rpc} refused, collapse {collapse_parents}");
            let request = |partial| SearchRequest {
                field: "vector".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector: fleet.qvec.clone(),
                k: N_DOCS as u32,
                filter: filter.into(),
                collapse_parents,
                allow_partial_results: Some(partial),
                ..Default::default()
            };
            fleet.faults.refuse(rpc, down);
            let partial = coordinator.search(Request::new(request(true))).await;
            let strict = coordinator.search(Request::new(request(false))).await;
            fleet.faults.heal();
            let partial = partial.unwrap().into_inner();
            assert_eq!(partial.status, QueryStatus::Warn as i32, "{what}");
            assert_eq!(partial.coverage, coverage(2, 1, 1), "{what}");
            let rows: Vec<u64> = partial.hits.iter().map(|hit| hit.vector_id).collect();
            let want = if collapse_parents { 2 } else { SHARD_DOCS };
            assert_eq!(rows.len(), want, "{what}: {rows:?}");
            assert!(rows.iter().all(|id| *id < SHARD_DOCS as u64), "{what}");
            assert_eq!(strict.unwrap_err().code(), down, "{what}");
        }
    }
    fleet.shard_0_calls.take_down(down);
    fleet.faults.take_down(down);
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: fleet.qvec.clone(),
        k: 4,
        ..Default::default()
    };
    let nobody = coordinator.search(Request::new(request)).await.unwrap_err();
    assert_eq!(nobody.code(), down, "no shard is left: {nobody}");
}

/// A clustered coordinator whose provider takes shard 1 down when it is asked
/// after that shard's live rows were read.
async fn losing_shard_1_once_its_live_rows_are_read(
    fleet: &FaultyFleet,
    down: tonic::Code,
) -> CoordinatorServiceImpl {
    // The provider is also asked for its identity before the live rows are
    // read: the shard goes down only once its `Health` was.
    let faults = fleet.faults.clone();
    let read = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let service = clustered_service().await.into_server();
    let service = tonic::service::interceptor::InterceptedService::new(service, move |request| {
        let calls = faults.calls("Health");
        if read.swap(calls, std::sync::atomic::Ordering::SeqCst) < calls {
            faults.take_down(down);
        }
        Ok(request)
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let backend =
        ClusteredTurboVecBackend::external(&address, pipestream_search::MAX_MESSAGE_BYTES);
    fleet.coordinator().with_clustered_turbovec(
        backend.unwrap(),
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
    )
}

/// Shard 1 goes down when the provider is asked, so after its live rows were
/// read. A plain search needs nothing more of it, and its rows were live. A
/// route that does need more runs again without them, drops them or fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lost_once_its_live_rows_are_read_is_not_answered_for_later() {
    let fleet = FaultyFleet::start().await;
    let down = tonic::Code::Unavailable;
    let coordinator = losing_shard_1_once_its_live_rows_are_read(&fleet, down).await;
    let search = |collapse_parents| SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: fleet.qvec.clone(),
        k: N_DOCS as u32,
        collapse_parents,
        ..Default::default()
    };
    let plain = coordinator.search(Request::new(search(false))).await;
    fleet.faults.heal();
    let plain = plain.unwrap().into_inner();
    assert_eq!(plain.status, QueryStatus::Success as i32);
    assert_eq!(plain.coverage, coverage(2, 2, 0));
    assert_eq!(plain.hits.len(), N_DOCS);

    // Only shard 1 knows its rows' parents, so the search runs again.
    let collapsed = coordinator.search(Request::new(search(true))).await;
    fleet.faults.heal();
    let collapsed = collapsed.unwrap().into_inner();
    assert_eq!(collapsed.coverage, coverage(2, 1, 1));
    let mut ids = collapsed.hits.iter().map(|hit| hit.vector_id);
    assert!(ids.all(|id| id < SHARD_DOCS as u64));

    let hybrid = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "zebra".into(),
        vector: fleet.qvec.clone(),
        k: N_DOCS as u32,
        legs: Some(HybridLegOptions {
            fusion_mode: FusionMode::GlobalRank as i32,
            leg_k: N_DOCS as u32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let hybrid = coordinator.hybrid_search(Request::new(hybrid)).await;
    fleet.faults.heal();
    let hybrid = hybrid.unwrap().into_inner();
    assert_eq!(hybrid.coverage, coverage(2, 1, 1));
    let mut ids = hybrid.hits.iter().map(|hit| hit.doc_id);
    assert!(ids.all(|id| id < SHARD_DOCS as u64));

    let balanced = DenseExecutionMode::Balanced as i32;
    let selection = common::dense_selection("vec", fleet.qvec.clone(), balanced, 0);
    let request = QueryRequest {
        k: N_DOCS as u32,
        selection: Some(selection),
        ..Default::default()
    };
    let queried = query(&coordinator, request).await;
    fleet.faults.heal();
    let queried = queried.expect_err("shard 1's rows cannot be certified");
    assert_eq!(queried.code(), down, "{queried}");
}

fn assert_only_a_cascade_fails(route: &str, partial: Result<HybridSearchResponse, tonic::Status>) {
    if route == "cascade" {
        let error = partial.expect_err("a cascade needs every shard");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
        return;
    }
    let partial = partial.unwrap();
    assert_eq!(partial.status, QueryStatus::Warn as i32, "{route}");
    assert_eq!(partial.coverage, coverage(2, 1, 1), "{route}");
    let mut ids = partial.hits.iter().map(|hit| hit.doc_id);
    assert!(ids.all(|id| id < SHARD_DOCS as u64), "{route}");
}

/// A strict hybrid fails, and so does a cascade, which needs every shard on
/// any backend. A hybrid that accepts a partial answer goes on without it.
#[tokio::test]
async fn a_clustered_hybrid_needs_the_label_range_of_each_shard_it_answers_for() {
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
    let of = |mode: FusionMode| HybridLegOptions {
        fusion_mode: mode as i32,
        ..global_rank
    };
    // A request that names no fusion runs the cascade; one that names
    // GLOBAL_RANK fuses the raw legs of every shard.
    // The cascade asks the provider first, and so reads the count of deleted
    // rows before the label ranges.
    for (route, legs, read) in [
        ("cascade", None, "the deleted-row count"),
        ("global rank", Some(global_rank), "the label range"),
        (
            "two level",
            Some(of(FusionMode::TwoLevel)),
            "the label range",
        ),
        ("blend", Some(of(FusionMode::ScoreBlend)), "the label range"),
    ] {
        let request = HybridSearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            text: "zebra".into(),
            vector: fleet.qvec.clone(),
            k: 8,
            legs,
            shard_timeout_ms: Some(LONG_SHARD_TIMEOUT.as_millis() as u32),
            allow_partial_results: Some(false),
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

        fleet.faults.refuse("Health", tonic::Code::Unavailable);
        let partial = HybridSearchRequest {
            allow_partial_results: Some(true),
            ..request.clone()
        };
        let partial = coordinator.hybrid_search(Request::new(partial)).await;
        fleet.faults.heal();
        assert_only_a_cascade_fails(route, partial.map(|response| response.into_inner()));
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
