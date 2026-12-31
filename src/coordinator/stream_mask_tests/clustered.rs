//! The clustered provider's routes read the skip mask once: the filter
//! bitmap pass asks the shards the request's one reading kept, and the
//! Query profile counts the shards that reading skipped, whether
//! `shard_pruning` changes right before or right after it.

use super::profile::{composite, dense, profiled, shard_counts};
use super::*;
use crate::clustered_turbovec::ClusteredTurboVecBackend;
use crate::link::{NodeLink, NodeWay};
use crate::pb::selection_score_strategy::Strategy;
use crate::pb::{
    AddDocumentsRequest, AddVectorsRequest, CascadeScore, DecomposedScore, IntegerValue, RrfScore,
};
use std::path::Path;
use tokio_stream::wrappers::TcpListenerStream;
use turbovec_grpc::{CoordinatorService, Index, IndexStore, NodeTable, ShardConfig};

/// One provider shard holding `labels`, each with the fleet's vector.
async fn provider_shard(labels: Vec<u64>) -> ShardConfig {
    let mut index = turbovec::TurboQuantIndex::from_parts(
        Some(DIM),
        4,
        0,
        Vec::new(),
        Vec::new(),
        vec![0.0; DIM],
        vec![1.0; DIM],
    )
    .unwrap();
    index.add_2d(&vec![0.25; labels.len() * DIM], DIM).unwrap();
    index.prepare();
    let store = IndexStore::new();
    let index_id = store.insert_labelled(Index::Positional(index), labels);
    let service = turbovec_grpc::TurboVecService::new(store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(service.into_query_server())
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    ShardConfig::with_index(address, index_id)
}

/// The fleet's shard at `first`, its rows ingested and kept at `dir`: only
/// sealed rows say what a vector backend was built from.
async fn kept_shard(dir: &Path, first: u64, years: [i64; 2], columns: &[&str]) -> NodeLink {
    let config = NodeConfig {
        slot_offset: first,
        index_path: Some(dir.join(format!("{first}.tv"))),
        integer_fields: columns.iter().map(|&column| column.into()).collect(),
        analysis_addr: Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
        vector_embedding: crate::harness::test_embedding(DIM),
        ..Default::default()
    };
    let mut link = NodeLink::local(Arc::new(NodeServiceImpl::open(config, None).unwrap()));
    let backend = crate::harness::embedded_backend_request(DIM, 4, &[0.0; DIM], &[1.0; DIM]);
    link.configure_vector_backend(backend).await.unwrap();
    let documents = years.map(|year| AddDocumentsRequest {
        text: "word".into(),
        analysis: Some(crate::analyzer::body_spec()),
        integers: columns
            .iter()
            .map(|&column| IntegerValue {
                field: column.into(),
                value: if column == "era" { year - 1900 } else { year },
            })
            .collect(),
        ..Default::default()
    });
    link.add_documents(tokio_stream::iter(documents))
        .await
        .unwrap();
    let vectors = AddVectorsRequest::vectors_only(
        vec![0.25; years.len() * DIM],
        DIM as u32,
        crate::harness::TEST_MODEL,
    );
    let vectors = crate::harness::beside(&link, tokio_stream::iter([vectors])).await;
    link.add_vectors(vectors).await.unwrap();
    link
}

/// The placed fleet with its vectors served by the clustered provider,
/// whose two shards hold the fleet's labels. When `stale`, the first shard has
/// other rows than the provider was built from.
async fn clustered(id: &str, pruning: bool, stale: bool) -> CoordinatorServiceImpl {
    let table = NodeTable::new(vec![
        provider_shard(vec![0, 1]).await,
        provider_shard(vec![100, 101]).await,
    ]);
    let backend = ClusteredTurboVecBackend::in_process(CoordinatorService::new(table));
    let dir = std::env::temp_dir().join(format!("psearch-mask-{id}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let links = [
        kept_shard(&dir, 0, [1990, 1995], &["year", "era"]).await,
        kept_shard(&dir, 100, [2010, 2015], &["year"]).await,
    ];
    let mut built_from = crate::harness::sealed_backend_rows(links.to_vec()).await;
    if stale {
        built_from.shards[0].sha256 = "0".repeat(64);
    }
    let nodes = links.map(|link| match link.way() {
        NodeWay::Local(node) => Arc::clone(node),
        NodeWay::Remote(_) => unreachable!("opened in this process"),
    });
    let coordinator = CoordinatorServiceImpl::with_local_nodes(nodes.to_vec())
        .with_clustered_turbovec(
            backend,
            "vector",
            crate::harness::embedding(crate::harness::TEST_MODEL, DIM),
            built_from,
        );
    placed(coordinator, pruning)
}

/// The selections whose clustered routes differ, by name.
fn shapes() -> [(&'static str, crate::pb::SelectionQuery); 4] {
    [
        ("dense", dense()),
        ("rrf", composite(Strategy::Rrf(RrfScore::default()))),
        (
            "cascade",
            composite(Strategy::Cascade(CascadeScore {
                gate_id: "dense".into(),
            })),
        ),
        (
            "decomposed",
            composite(Strategy::Decomposed(DecomposedScore::default())),
        ),
    ]
}

/// The backend is out of date for shard 0, and the filter keeps no row of it. The
/// answer has every row, whether placement rules the shard out or its filter does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_the_filter_rules_out_does_not_fail_the_search() {
    for (pruning, allow_partial) in [(false, true), (true, true), (true, false)] {
        let id = format!("outdated-{pruning}-{allow_partial}");
        let coordinator = clustered(&id, pruning, true).await;
        let request = crate::pb::SearchRequest {
            field: "vector".into(),
            embedding_model: crate::harness::TEST_MODEL.into(),
            vector: vec![0.25; DIM],
            k: 4,
            filter: RECENT.cel.into(),
            allow_partial_results: Some(allow_partial),
            ..Default::default()
        };
        let found = coordinator.search(tonic::Request::new(request)).await;
        let found = found.unwrap_or_else(|error| panic!("{id}: {error}"));
        let hits = found.into_inner().hits;
        let ids: Vec<u64> = hits.iter().map(|hit| hit.vector_id).collect();
        assert_eq!(ids, [100, 101], "{id}");
    }
}

/// A shard whose rows are not those the backend was built from is no matter
/// to a search whose filter the shard has no row for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renumbered_shard_the_filter_rules_out_changes_nothing() {
    for (shape, selection) in shapes() {
        let mut answers = Vec::new();
        for (stale, partial) in [(false, false), (true, false), (true, true)] {
            let id = format!("clustered-ruled-out-{shape}-{stale}-{partial}");
            let coordinator = clustered(&id, true, stale).await;
            let mut request = profiled(&id, RECENT, Some(selection.clone()));
            request.allow_partial_results = Some(partial);
            let answer = coordinator.query(tonic::Request::new(request)).await;
            let answer = answer.unwrap_or_else(|error| panic!("{id}: {error}"));
            let answer = answer.into_inner();
            assert_eq!(answer.status, crate::pb::QueryStatus::Success as i32);
            let hits = answer.hits.iter();
            let hits: Vec<_> = hits.map(|hit| (hit.doc_id, hit.score.to_bits())).collect();
            answers.push(hits);
        }
        assert!(!answers[0].is_empty(), "{shape}");
        assert_eq!(answers[1], answers[0], "{shape}, strict");
        assert_eq!(answers[2], answers[0], "{shape}, partial");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clustered_query_asks_and_counts_the_shards_of_its_one_reading() {
    for (shape, selection) in shapes() {
        for case in Case::over(&[RECENT]) {
            let id = case.id(&format!("clustered-{shape}"));
            let coordinator = clustered(&id, case.pruning, false).await;
            case.flip(&coordinator, &id);
            let request = profiled(&id, case.filter, Some(selection.clone()));
            let counts = shard_counts(&coordinator, request).await;
            // The filter bitmap pass asked the shards of the one reading.
            assert_eq!(opened(&id), case.kept(), "{id}: bitmap pass");
            let skipped = case.kept().iter().filter(|&&kept| !kept).count() as u32;
            // The coverage plans the shards of that reading, those the filter
            // pass asked.
            assert_eq!(
                counts,
                (2, skipped, 2 - skipped),
                "{id}: the shards the run skipped"
            );
        }
    }
}
