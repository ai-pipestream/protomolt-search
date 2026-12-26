//! A clustered vector backend answers with the row ids the product shards
//! had when it was built. Once a shard numbers its rows anew, the shard is
//! left out by name until the backend is built from it again.

use super::clustered_loss::clustered_service;
use super::*;
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::harness::{sealed_backend_rows_at, start_opened_node, start_relay};
use pipestream_search::pb::{
    install_snapshot_from_request, BackendRows, CheckBackendRowsRequest, CompactShardRequest,
    InstallSnapshotFromRequest, QueryIssueReason, QueryStatus,
};

/// The fleet's two shards on disk, each with a log.
struct StoredFleet {
    addrs: Vec<String>,
    _handles: Vec<ShardGuard>,
    _dir: dir::TestDir,
}

async fn stored_fleet(tag: &str) -> StoredFleet {
    let dir = dir::tempdir(tag);
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for shard in 0..2 {
        let mut spec = fleet_shard_spec(shard, false, TURBO_ANALYSIS_BACKEND);
        spec.config.index_path = Some(dir.join(format!("shard{shard}.tv")));
        spec.config.wal = true;
        spec.config.wal_buckets = 8;
        let (addr, handle) = start_shard(spec).await;
        addrs.push(addr);
        handles.push(handle);
    }
    StoredFleet {
        addrs,
        _handles: handles,
        _dir: dir,
    }
}

fn embedded(addrs: &[String]) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs.to_vec())
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
        .with_allow_partial_results(true)
}

async fn clustered(addrs: &[String], built_from: &BackendRows) -> CoordinatorServiceImpl {
    embedded(addrs).with_clustered_turbovec(
        ClusteredTurboVecBackend::in_process(clustered_service().await),
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
        built_from.clone(),
    )
}

fn everything(allow_partial: Option<bool>) -> SearchRequest {
    SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: fleet_corpus()[..DIM].to_vec(),
        k: N_DOCS as u32,
        allow_partial_results: allow_partial,
        ..Default::default()
    }
}

async fn found(coordinator: &CoordinatorServiceImpl) -> Vec<(u64, u32)> {
    let hits = coordinator.search(Request::new(everything(Some(false))));
    let hits = hits.await.unwrap().into_inner().hits;
    hits.iter()
        .map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect()
}

async fn node(addr: &str) -> NodeServiceClient<tonic::transport::Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

async fn delete(addr: &str, id: u64) {
    let request = DeleteDocumentsRequest {
        doc_ids: vec![id],
        ..Default::default()
    };
    node(addr).await.delete_documents(request).await.unwrap();
}

async fn compact(addr: &str) {
    let request = CompactShardRequest::default();
    node(addr).await.compact_shard(request).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compacted_shard_is_left_out_by_name_until_the_backend_is_rebuilt() {
    let fleet = stored_fleet("compacted").await;
    let addrs = &fleet.addrs;
    let built_from = sealed_backend_rows_at(addrs).await;
    delete(&addrs[0], 0).await;
    let coordinator = clustered(addrs, &built_from).await;
    // A delete, and a flush that seals nothing new, leave every row its id.
    node(&addrs[0]).await.flush(FlushRequest {}).await.unwrap();
    assert_eq!(found(&coordinator).await, found(&embedded(addrs)).await);

    compact(&addrs[0]).await;
    let refusal = coordinator.search(Request::new(everything(Some(false))));
    let refusal = refusal.await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
    for named in ["first id is 0", "rebuild the backend"] {
        assert!(refusal.message().contains(named), "{}", refusal.message());
    }
    let whole = found(&embedded(addrs)).await;
    let of_shard_1: Vec<_> = whole
        .into_iter()
        .filter(|(id, _)| *id >= SHARD_DOCS as u64)
        .collect();
    for filter in ["", "year >= 0"] {
        let request = SearchRequest {
            filter: filter.into(),
            ..everything(None)
        };
        let partial = coordinator.search(Request::new(request)).await.unwrap();
        let partial = partial.into_inner();
        assert_eq!(partial.status, QueryStatus::Warn as i32);
        assert_eq!(partial.coverage, coverage(2, 1, 1));
        let reason = QueryIssueReason::BackendOutOfDate as i32;
        let issues: Vec<_> = partial.issues.iter().map(|i| (i.reason, i.shard)).collect();
        assert_eq!(issues, [(reason, Some(0))], "{filter:?}");
        assert!(partial.issues[0].detail.contains("rebuild the backend"));
        let rows: Vec<_> = partial
            .hits
            .iter()
            .map(|hit| (hit.vector_id, hit.score.to_bits()))
            .collect();
        assert_eq!(rows, of_shard_1, "{filter:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_search_and_a_query_leave_a_compacted_shard_out() {
    let fleet = stored_fleet("compacted-hybrid").await;
    let addrs = &fleet.addrs;
    let built_from = sealed_backend_rows_at(addrs).await;
    delete(&addrs[0], 0).await;
    let coordinator = clustered(addrs, &built_from).await;
    compact(&addrs[0]).await;
    let request = |partial| HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: fleet_corpus()[..DIM].to_vec(),
        text: "zebra".into(),
        k: N_DOCS as u32,
        legs: Some(HybridLegOptions {
            leg_k: N_DOCS as u32,
            fusion_mode: FusionMode::GlobalRank as i32,
            ..Default::default()
        }),
        allow_partial_results: partial,
        ..Default::default()
    };
    let hybrid = coordinator.hybrid_search(Request::new(request(None))).await;
    let hybrid = hybrid.unwrap().into_inner();
    assert_eq!(hybrid.status, QueryStatus::Warn as i32);
    assert!(!hybrid.hits.is_empty());
    assert!(hybrid
        .hits
        .iter()
        .all(|hit| hit.doc_id >= SHARD_DOCS as u64));
    let refused = coordinator.hybrid_search(Request::new(request(Some(false))));
    let refused = refused.await.unwrap_err();
    assert!(refused.message().contains("out of date"), "{refused:?}");

    let query = |partial| QueryRequest {
        k: N_DOCS as u32,
        selection: Some(common::dense_selection(
            "dense",
            fleet_corpus()[..DIM].to_vec(),
            DenseExecutionMode::Balanced as i32,
            DensePrecisionRequest::Quantized as i32,
        )),
        allow_partial_results: partial,
        ..Default::default()
    };
    let answer = coordinator.query(Request::new(query(None))).await;
    let answer = answer.unwrap().into_inner();
    assert_eq!(answer.status, QueryStatus::Warn as i32);
    assert_eq!(answer.hits.len(), SHARD_DOCS);
    assert!(answer
        .hits
        .iter()
        .all(|hit| hit.doc_id >= SHARD_DOCS as u64));
    let refused = coordinator.query(Request::new(query(Some(false)))).await;
    assert!(refused.unwrap_err().message().contains("out of date"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_the_backend_does_not_name_is_left_out() {
    let fleet = stored_fleet("unnamed").await;
    let mut built_from = sealed_backend_rows_at(&fleet.addrs).await;
    built_from.shards.pop();
    let coordinator = clustered(&fleet.addrs, &built_from).await;
    let refusal = coordinator.search(Request::new(everything(Some(false))));
    let refusal = refusal.await.unwrap_err();
    let named = format!("names no rows of the shard whose first id is {SHARD_DOCS}");
    assert!(refusal.message().contains(&named), "{}", refusal.message());
    let partial = coordinator.search(Request::new(everything(None))).await;
    let partial = partial.unwrap().into_inner();
    assert_eq!(partial.coverage, coverage(2, 1, 1));
    assert!(partial.hits.iter().all(|h| h.vector_id < SHARD_DOCS as u64));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_checks_and_counts_the_shards_below_it() {
    let fleet = stored_fleet("relayed").await;
    let addrs = &fleet.addrs;
    let built_from = sealed_backend_rows_at(addrs).await;
    let (near, _, _near) = start_relay(addrs.clone()).await;
    let (far, _, _far) = start_relay(vec![near.clone()]).await;
    delete(&addrs[1], 5).await;
    let want = found(&embedded(addrs)).await;
    assert_eq!(want.len(), N_DOCS - 1);
    for addr in [near.clone(), far.clone()] {
        assert_eq!(found(&clustered(&[addr], &built_from).await).await, want);
    }
    compact(&addrs[1]).await;
    for addr in [near, far] {
        let coordinator = clustered(&[addr], &built_from).await;
        let refusal = coordinator.search(Request::new(everything(Some(false))));
        let message = refusal.await.unwrap_err().message().to_string();
        let named = format!("first id is {SHARD_DOCS}");
        assert!(message.contains(&named), "{message}");
    }
}

/// Whether the shard at `addr` still holds the rows `built_from` records.
async fn agrees(addr: &str, built_from: &BackendRows) -> bool {
    let request = CheckBackendRowsRequest {
        built_from: Some(built_from.clone()),
    };
    match node(addr).await.check_backend_rows(request).await {
        Ok(_) => true,
        Err(refusal) => {
            assert!(pipestream_search::backend_rows::is_out_of_date(&refusal));
            false
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_restarts_and_copies_keep_the_rows_and_a_snapshot_of_others_does_not() {
    let dir = dir::tempdir("copies");
    let mut spec = fleet_shard_spec(0, false, TURBO_ANALYSIS_BACKEND);
    spec.config.index_path = Some(dir.join("shard.tv"));
    spec.config.wal = true;
    spec.config.wal_buckets = 8;
    let config = spec.config.clone();
    let (addr, handle) = start_shard(spec).await;
    let addrs = [addr];
    let built_from = sealed_backend_rows_at(&addrs).await;
    let export = |name: &str| (dir.join(name), addrs[0].clone());
    let copy = |(path, from): (std::path::PathBuf, String)| async move {
        let made = pipestream_search::snapshot::export_snapshot(&from, &path).await;
        made.unwrap();
        install_snapshot_from_request::Source::Directory(path.display().to_string())
    };
    let before = copy(export("before")).await;
    // Rows sealed later leave the recorded ones as they are.
    let later = fleet_shard_spec(1, false, TURBO_ANALYSIS_BACKEND);
    let mut client = node(&addrs[0]).await;
    client
        .add_documents(tokio_stream::iter(later.docs))
        .await
        .unwrap();
    let vectors = AddVectorsRequest::vectors_only(later.vectors, DIM as u32);
    client
        .add_vectors(tokio_stream::iter([vectors]))
        .await
        .unwrap();
    let grown = sealed_backend_rows_at(&addrs).await;
    assert_ne!(grown, built_from);
    assert!(agrees(&addrs[0], &built_from).await && agrees(&addrs[0], &grown).await);

    delete(&addrs[0], 0).await;
    compact(&addrs[0]).await;
    assert!(!agrees(&addrs[0], &built_from).await && !agrees(&addrs[0], &grown).await);
    let after = copy(export("after")).await;
    let compacted = sealed_backend_rows_at(&addrs).await;
    drop(client);
    drop(handle);

    let mut again = config.clone();
    again.index_path = Some(dir.join("copy.tv"));
    let (copied, copy_handle) = start_opened_node(again).await;
    for (source, holds, lacks) in [
        (before, &built_from, &compacted),
        (after, &compacted, &built_from),
    ] {
        let request = InstallSnapshotFromRequest {
            source: Some(source),
            ..Default::default()
        };
        let mut client = node(&copied).await;
        client.install_snapshot_from(request).await.unwrap();
        assert!(agrees(&copied, holds).await && !agrees(&copied, lacks).await);
    }
    copy_handle.abort();
    let (reopened, again) = start_opened_node(config).await;
    assert!(agrees(&reopened, &compacted).await && !agrees(&reopened, &built_from).await);
    again.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_compacted_while_a_search_reads_it_fails_the_search() {
    let fleet = FaultyFleet::start().await;
    let backend = ClusteredTurboVecBackend::in_process(clustered_service().await);
    let coordinator = fleet.over(backend).await;
    let pipestream_search::link::NodeLink::Remote(mut shard) = fleet.node(0) else {
        panic!("the fleet's shards are served");
    };
    let gone = DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    };
    shard.delete_documents(gone).await.unwrap();
    // The search checks the shard before it asks the backend and once more
    // when it has its rows.
    fleet
        .shard_0_calls
        .change_after("CheckBackendRows", 1, async move {
            let request = CompactShardRequest::default();
            shard.compact_shard(request).await.unwrap();
        });
    let overtaken = coordinator.search(Request::new(everything(None))).await;
    assert!(fleet.shard_0_calls.changed());
    let overtaken = overtaken.unwrap_err();
    assert_eq!(overtaken.code(), tonic::Code::Unavailable, "{overtaken}");
    let named = "shard 0 changed while this search read it";
    assert!(overtaken.message().contains(named), "{overtaken}");
    let after = coordinator.search(Request::new(everything(None))).await;
    assert_eq!(after.unwrap().into_inner().coverage, coverage(2, 1, 1));
}
