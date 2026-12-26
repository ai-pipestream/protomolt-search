//! A running shard installs a snapshot with a binding, a calibration and no
//! rows, and then takes its first rows.

use super::live_and_replay_reshard::routed_mapped_range;
use super::*;
use pipestream_search::pb::install_snapshot_from_request::Source;
use pipestream_search::pb::InstallSnapshotFromRequest;

type Client = NodeServiceClient<tonic::transport::Channel>;

/// The mapped shard at `path`, opened and served: its address and a client.
async fn serve(path: &std::path::Path, analysis: &str) -> (String, Client) {
    let config = NodeConfig {
        index_path: Some(path.to_path_buf()),
        wal: true,
        ..case_node_config(analysis.to_string())
    };
    let (addr, _node) = start_opened_node(config).await;
    let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    (addr, client)
}

/// Bind the shard and write the first `rows` mapped documents.
async fn write(shard: &mut Client, rows: usize) {
    let requests = tokio_stream::iter(routed_mapped_range(0, rows));
    shard.ingest_mapped(requests).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_receiver_seals_its_first_rows_after_a_snapshot_without_any() {
    let (analysis, _mock) = start_mock_analysis().await;
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("tvmapped_install_no_rows_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let (source_addr, mut source) = serve(&root.join("source.tv"), &analysis).await;
    seed_calibration(&source_addr).await;
    write(&mut source, 0).await;
    source.flush(FlushRequest {}).await.unwrap();

    let (_, mut receiver) = serve(&root.join("receiver.tv"), &analysis).await;
    let install = InstallSnapshotFromRequest {
        source: Some(Source::PeerAddr(source_addr)),
        ..Default::default()
    };
    receiver.install_snapshot_from(install).await.unwrap();
    write(&mut receiver, 2).await;
    receiver
        .flush(FlushRequest {})
        .await
        .expect("the receiver seals its first rows");
    let (_, mut reopened) = serve(&root.join("receiver.tv"), &analysis).await;
    let health = reopened.health(HealthRequest {}).await.unwrap();
    let health = health.into_inner();
    assert_eq!((health.document_slots, health.num_vectors), (2, 2));
    std::fs::remove_dir_all(root).ok();
}
