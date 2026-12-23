//! The clustered provider's routes read the skip mask once: the filter
//! bitmap pass asks the shards the request's one reading kept, and the
//! Query profile counts the shards that reading skipped, whether
//! `shard_pruning` changes right before or right after it.

use super::profile::{composite, dense, profiled, shard_counts};
use super::*;
use crate::clustered_turbovec::ClusteredTurboVecBackend;
use crate::pb::selection_score_strategy::Strategy;
use crate::pb::{CascadeScore, DecomposedScore, RrfScore};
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

/// The placed fleet with its vectors served by the clustered provider,
/// whose two shards hold the fleet's labels.
async fn clustered(pruning: bool) -> CoordinatorServiceImpl {
    let table = NodeTable::new(vec![
        provider_shard(vec![0, 1]).await,
        provider_shard(vec![100, 101]).await,
    ]);
    let backend = ClusteredTurboVecBackend::in_process(CoordinatorService::new(table));
    let nodes = fleet().map(Arc::new).to_vec();
    let coordinator = CoordinatorServiceImpl::with_local_nodes(nodes).with_clustered_turbovec(
        backend,
        "vector",
        crate::harness::embedding(crate::harness::TEST_MODEL, DIM),
    );
    placed(coordinator, pruning)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clustered_query_asks_and_counts_the_shards_of_its_one_reading() {
    let shapes = [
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
    ];
    for (shape, selection) in shapes {
        for case in Case::over(&[RECENT]) {
            let coordinator = clustered(case.pruning).await;
            let id = case.id(&format!("clustered-{shape}"));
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
