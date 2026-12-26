//! Product-shard FP32 sidecars whose row count differs from the clustered
//! backend they rescore for.

use super::*;
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use tonic::Code;

/// A coordinator over `backend` with one product shard holding `sidecar`.
async fn with_sidecar(
    backend: &ClusteredTurboVecBackend,
    calibration: &[f32],
    sidecar: &[&[f32]],
) -> (
    CoordinatorServiceImpl,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    DirGuard,
) {
    let (shift, scale) = fit_calibration(DIM, 4, calibration);
    let dir = DirGuard::new("sidecar");
    let cfg = NodeConfig {
        index_path: Some(dir.0.join("shard.tv")),
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        facet_fields: vec!["court".into()],
        ..Default::default()
    };
    let (addr, handle) = start_node(seeded_index(DIM, 4, &shift, &scale), cfg).await;
    let addrs = [addr];
    append_rows(&addrs[0], sidecar[0], 0, "ca9").await;
    let built_from = sealed_backend_rows_at(&addrs).await;
    let mut start_id = sidecar[0].len() / DIM;
    for rows in &sidecar[1..] {
        append_rows(&addrs[0], rows, start_id, "ca9").await;
        start_id += rows.len() / DIM;
    }
    let coord = CoordinatorServiceImpl::new(addrs.to_vec()).with_clustered_turbovec(
        backend.clone(),
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
        built_from.clone(),
    );
    (coord, handle, dir)
}

fn fp32(qvec: &[f32], mode: Mode, selection_k: u32) -> QueryRequest {
    QueryRequest {
        k: 5,
        selection_k,
        selection: Some(dense_leaf(qvec, mode, Precision::Fp32)),
        ..Default::default()
    }
}

/// A product-shard sidecar holding fewer rows than the clustered backend
/// cannot certify it: FP32 EXHAUSTIVE refuses and names both counts, and a
/// BALANCED pool refuses the first candidate that no shard recorded, before
/// it looks for a row to rescore.
pub(super) async fn assert_sidecar_behind_refuses(
    backend: &ClusteredTurboVecBackend,
    partial: &[f32],
    qvec: &[f32],
) {
    let (coord, handle, _dir) = with_sidecar(backend, partial, &[partial]).await;
    let rows = partial.len() / DIM;
    let exhaustive = coord
        .query(Request::new(fp32(qvec, Mode::Exhaustive, 0)))
        .await
        .unwrap_err();
    // A pool of every clustered row holds the rows the sidecar lacks.
    let balanced = coord
        .query(Request::new(fp32(qvec, Mode::Balanced, 2 * rows as u32)))
        .await
        .unwrap_err();
    handle.abort();
    for (err, named) in [
        (&exhaustive, format!("holds {rows} rows")),
        (&exhaustive, format!("serves {}", rows * 2)),
        (
            &balanced,
            "which its built_from does not record".to_string(),
        ),
    ] {
        assert_eq!(err.code(), Code::FailedPrecondition, "{}", err.message());
        assert!(err.message().contains(&named), "{}", err.message());
    }
}

/// Product shards that ingested ahead of the clustered backend still hold
/// every row it can return, so a BALANCED FP32 pool rescores; only the
/// EXHAUSTIVE certificate needs the two row counts to agree.
pub(super) async fn assert_sidecar_ahead_serves_balanced_only(
    backend: &ClusteredTurboVecBackend,
    corpus: &[f32],
    qvec: &[f32],
) {
    const AHEAD: usize = 8;
    let ahead = unit_vectors(AHEAD, DIM, 0xC105_9902);
    let (coord, handle, _dir) = with_sidecar(backend, corpus, &[corpus, &ahead]).await;
    let rows = corpus.len() / DIM;
    let balanced = run_query(&coord, fp32(qvec, Mode::Balanced, 10)).await;
    assert_eq!(balanced.hits.len(), 5);
    // Every hit is a row the clustered backend serves, scored in FP32.
    assert!(balanced.hits.iter().all(|hit| (hit.doc_id as usize) < rows));
    let out = balanced.dense_execution.unwrap();
    assert_eq!(out.resolved_mode, Mode::Balanced as i32);
    assert_eq!(out.coverage, DenseCoverage::CandidateSet as i32);
    assert_eq!(out.output_precision, DenseScorePrecision::Fp32 as i32);
    let err = coord
        .query(Request::new(fp32(qvec, Mode::Exhaustive, 0)))
        .await
        .unwrap_err();
    handle.abort();
    assert_eq!(err.code(), Code::FailedPrecondition, "{}", err.message());
    assert!(
        err.message()
            .contains(&format!("holds {} rows", rows + AHEAD))
            && err.message().contains(&format!("serves {rows}")),
        "{}",
        err.message()
    );
}
