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
pub(super) struct StoredFleet {
    pub(super) addrs: Vec<String>,
    _handles: Vec<ShardGuard>,
    _dir: dir::TestDir,
}

pub(super) async fn stored_fleet(tag: &str) -> StoredFleet {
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

pub(super) fn embedded(addrs: &[String]) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs.to_vec())
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
        .with_allow_partial_results(true)
}

pub(super) async fn clustered(
    addrs: &[String],
    built_from: &BackendRows,
) -> CoordinatorServiceImpl {
    embedded(addrs).with_clustered_turbovec(
        ClusteredTurboVecBackend::in_process(clustered_service().await),
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
        built_from.clone(),
    )
}

pub(super) fn everything(allow_partial: Option<bool>) -> SearchRequest {
    SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: fleet_corpus()[..DIM].to_vec(),
        k: N_DOCS as u32,
        allow_partial_results: allow_partial,
        ..Default::default()
    }
}

pub(super) async fn found(coordinator: &CoordinatorServiceImpl) -> Vec<(u64, u32)> {
    let hits = coordinator.search(Request::new(everything(Some(false))));
    let hits = hits.await.unwrap().into_inner().hits;
    hits.iter()
        .map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect()
}

async fn node(addr: &str) -> NodeServiceClient<tonic::transport::Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

pub(super) async fn delete(addr: &str, id: u64) {
    let request = DeleteDocumentsRequest {
        doc_ids: vec![id],
        ..Default::default()
    };
    node(addr).await.delete_documents(request).await.unwrap();
}

pub(super) async fn add(addr: &str, documents: Vec<AddDocumentsRequest>, vectors: &[f32]) {
    let mut client = node(addr).await;
    let documents = tokio_stream::iter(documents);
    client.add_documents(documents).await.unwrap();
    let vectors = AddVectorsRequest::vectors_only(vectors.to_vec(), DIM as u32);
    let vectors = tokio_stream::iter([vectors]);
    client.add_vectors(vectors).await.unwrap();
}

pub(super) async fn compact(addr: &str) {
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
    add(&addrs[0], later.docs, &later.vectors).await;
    let grown = sealed_backend_rows_at(&addrs).await;
    assert_ne!(grown, built_from);
    assert!(agrees(&addrs[0], &built_from).await && agrees(&addrs[0], &grown).await);

    delete(&addrs[0], 0).await;
    compact(&addrs[0]).await;
    assert!(!agrees(&addrs[0], &built_from).await && !agrees(&addrs[0], &grown).await);
    let after = copy(export("after")).await;
    let compacted = sealed_backend_rows_at(&addrs).await;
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

/// Delete shard 0's first row now, and pack the others once the shard has
/// answered `passed` more calls of the RPC `rpc`, before the next one.
async fn compact_shard_0_after(fleet: &FaultyFleet, rpc: &'static str, passed: usize) {
    let pipestream_search::link::NodeWay::Remote(mut shard) = fleet.node(0).way().clone() else {
        panic!("the fleet's shards are served");
    };
    let gone = DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    };
    shard.delete_documents(gone).await.unwrap();
    let compact = async move {
        let request = CompactShardRequest::default();
        shard.compact_shard(request).await.unwrap();
    };
    fleet.shard_0_calls.change_after(rpc, passed, compact);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_compacted_while_a_search_reads_it_fails_the_search() {
    let fleet = FaultyFleet::start().await;
    let backend = ClusteredTurboVecBackend::in_process(clustered_service().await);
    let coordinator = fleet.over(backend).await;
    // The search checks the shard before it asks the backend and once more
    // when it has its rows.
    compact_shard_0_after(&fleet, "CheckBackendRows", 1).await;
    let overtaken = coordinator.search(Request::new(everything(None))).await;
    assert!(fleet.shard_0_calls.changed());
    let overtaken = overtaken.unwrap_err();
    assert_eq!(overtaken.code(), tonic::Code::Unavailable, "{overtaken}");
    let named = "shard 0 changed while this search read it";
    assert!(overtaken.message().contains(named), "{overtaken}");
    let after = coordinator.search(Request::new(everything(None))).await;
    assert_eq!(after.unwrap().into_inner().coverage, coverage(2, 1, 1));
}

/// Row 0 goes, one row comes, and a compaction packs them: the shard has as
/// many rows as recorded, in one segment from the same first id, and each id
/// names another row. Only the content of the segments tells.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_that_keeps_the_row_count_is_noticed() {
    let dir = dir::tempdir("same-count");
    let mut spec = fleet_shard_spec(0, false, TURBO_ANALYSIS_BACKEND);
    spec.config.index_path = Some(dir.join("shard.tv"));
    spec.config.wal = true;
    // One bucket compacts into one segment, as the first flush made.
    spec.config.wal_buckets = 1;
    let (addr, _handle) = start_shard(spec).await;
    let addrs = [addr];
    let built_from = sealed_backend_rows_at(&addrs).await;
    delete(&addrs[0], 0).await;
    let more = fleet_shard_spec(1, false, TURBO_ANALYSIS_BACKEND);
    add(&addrs[0], more.docs[..1].to_vec(), &more.vectors[..DIM]).await;
    node(&addrs[0]).await.flush(FlushRequest {}).await.unwrap();
    compact(&addrs[0]).await;
    let now = sealed_backend_rows_at(&addrs).await;
    let extent = |rows: &BackendRows| (rows.shards[0].first_id, rows.shards[0].rows);
    assert_eq!(extent(&now), extent(&built_from));
    assert!(!agrees(&addrs[0], &built_from).await);
}

/// The backend holds a row that was added after the shard's rows were
/// recorded. Its id is not vouched for, so a search that meets it fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backend_row_outside_the_record_fails_the_search_by_name() {
    let dir = dir::tempdir("unrecorded");
    let mut spec = fleet_shard_spec(0, false, TURBO_ANALYSIS_BACKEND);
    spec.config.index_path = Some(dir.join("shard0.tv"));
    let (first, _first) = start_shard(spec).await;
    let mut spec = fleet_shard_spec(1, false, TURBO_ANALYSIS_BACKEND);
    spec.config.index_path = Some(dir.join("shard1.tv"));
    let last_document = spec.docs.split_off(SHARD_DOCS - 1);
    let last_vector = spec.vectors.split_off((SHARD_DOCS - 1) * DIM);
    let (second, _second) = start_shard(spec).await;
    let addrs = [first, second];
    let built_from = sealed_backend_rows_at(&addrs).await;
    add(&addrs[1], last_document, &last_vector).await;
    let refused = clustered(&addrs, &built_from)
        .await
        .search(Request::new(everything(None)))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    let named = format!("holds row {}, which its built_from", N_DOCS - 1);
    assert!(refused.message().contains(&named), "{refused}");
    let recorded = sealed_backend_rows_at(&addrs).await;
    let whole = found(&clustered(&addrs, &recorded).await).await;
    assert_eq!(whole, found(&embedded(&addrs)).await);
}

/// The provisional revisions of a streamed query are read at the versions it
/// began with, so none shows a row under the id a compaction gave another.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_query_shows_no_row_of_a_shard_compacted_under_it() {
    let fleet = FaultyFleet::start().await;
    let backend = ClusteredTurboVecBackend::in_process(clustered_service().await);
    let coordinator = fleet.over(backend).await;
    let request = QueryRequest {
        k: N_DOCS as u32,
        selection: Some(common::dense_selection(
            "dense",
            fleet.qvec.clone(),
            DenseExecutionMode::Balanced as i32,
            DensePrecisionRequest::Quantized as i32,
        )),
        ..Default::default()
    };
    let shown = |events: &[QueryStreamResponse]| {
        let (revisions, _) = stream_parts(events);
        revisions.iter().filter(|r| !r.hits.is_empty()).count()
    };
    let undisturbed = streamed_query(&coordinator, Some(request.clone())).await;
    assert!(shown(&undisturbed) > 1, "a provisional revision has rows");

    // The backend has answered when the rows' identities are read for the
    // first revision that shows them.
    compact_shard_0_after(&fleet, "FetchValues", 0).await;
    let overtaken = streamed_query(&coordinator, Some(request)).await;
    assert!(fleet.shard_0_calls.changed());
    assert_eq!(shown(&overtaken), 0);
    let (_, completion) = stream_parts(&overtaken);
    assert_eq!(completion.status, QueryStatus::Failed as i32);
    assert!(completion.response.is_none());
}

/// Shard 0 packs its rows before it says which parents they have, and is gone
/// before it is asked for the last time whether it still numbers them as the
/// backend does. Its rows would stand under the parents of others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_a_shard_cannot_confirm_leave_the_answer() {
    let fleet = FaultyFleet::start().await;
    let backend = ClusteredTurboVecBackend::in_process(clustered_service().await);
    let coordinator = fleet.over(backend).await;
    compact_shard_0_after(&fleet, "ResolveParents", 0).await;
    let down = tonic::Code::Unavailable;
    fleet
        .shard_0_calls
        .refuse_after("CheckBackendRows", 2, down);
    let request = |partial| SearchRequest {
        collapse_parents: true,
        ..everything(Some(partial))
    };
    let answer = coordinator.search(Request::new(request(true))).await;
    assert!(fleet.shard_0_calls.changed());
    let answer = answer.unwrap().into_inner();
    assert_eq!(answer.status, QueryStatus::Warn as i32);
    assert_eq!(answer.coverage, coverage(2, 1, 1));
    let lost: Vec<_> = answer.issues.iter().map(|issue| issue.shard).collect();
    assert_eq!(lost, [Some(0)]);
    assert!(!answer.hits.is_empty());
    let mut ids = answer.hits.iter().map(|hit| hit.vector_id);
    assert!(ids.all(|id| id >= SHARD_DOCS as u64), "{:?}", answer.hits);
    let strict = coordinator.search(Request::new(request(false))).await;
    assert_eq!(strict.unwrap_err().code(), down);
}
