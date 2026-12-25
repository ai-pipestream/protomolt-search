//! What a shard refuses while one of its compactions runs. Each request is
//! made from inside the compaction, at a step it has reached, so it can come
//! neither before the compaction began nor after it ended.

use super::wal_clock::delete_row;
use super::*;
use crate::compaction::segment_staging_hook::{self, Point};
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::node_service_server::NodeService;
use crate::pb::{
    CompactShardRequest, CompactShardResponse, ExportSnapshotRequest, HealthRequest,
    InstallSnapshotFromRequest,
};

/// A shard with five rows, two of them deleted.
fn shard_to_compact(label: &str) -> (NodeConfig, NodeServiceImpl) {
    let (config, node) = wal_shard(label);
    flush_rows(&node, "row", 5);
    delete_row(&node, 1);
    delete_row(&node, 2);
    node.flush_index().unwrap();
    (config, node)
}

async fn compact(node: &NodeServiceImpl) -> Result<CompactShardResponse, Status> {
    let request = tonic::Request::new(CompactShardRequest::default());
    let response = NodeService::compact_shard(node, request).await;
    response.map(tonic::Response::into_inner)
}

/// Run `during` on the compaction's own thread once it has built what it will
/// install, and before it fences writers.
fn during_the_next_compaction<F>(
    config: &NodeConfig,
    during: impl FnOnce(NodeServiceImpl) -> F + Send + 'static,
) where
    F: std::future::Future<Output = ()>,
{
    let index_path = config.index_path.clone().unwrap();
    segment_staging_hook::install_at(Point::CaughtUp, index_path, |node| {
        tokio::runtime::Handle::current().block_on(during(node.clone()));
        Ok(())
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_compaction_refuses_while_the_first_runs() {
    let (config, node) = shard_to_compact("overlap-compaction");
    let (seen, refused) = std::sync::mpsc::channel();
    during_the_next_compaction(&config, |node| async move {
        seen.send(compact(&node).await).unwrap();
    });
    let first = compact(&node).await.unwrap();
    assert_eq!(first.tombstones_reclaimed, 2);
    assert_eq!(first.wal_generation, 1);
    let refusal = refused.try_recv().unwrap().unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
    assert!(refusal.message().contains("already running"), "{refusal:?}");

    // The first one is over, and another may run.
    assert_eq!(compact(&node).await.unwrap().wal_generation, 2);
    drop(node);
    remove_shard(&config);
}

/// A snapshot installed under a running compaction rotates the log: the
/// compaction aborts by name and the shard serves the snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_installed_during_a_compaction_aborts_it() {
    let (config, node) = shard_to_compact("overlap-snapshot");
    let index_path = config.index_path.clone().unwrap();
    let repository = index_path.with_file_name("repository");
    let directory = repository.display().to_string();
    let export = ExportSnapshotRequest {
        directory: directory.clone(),
    };
    NodeService::export_snapshot(&node, tonic::Request::new(export))
        .await
        .unwrap();
    // Not in the snapshot, so its installation shows.
    flush_rows(&node, "later", 2);

    during_the_next_compaction(&config, |node| async move {
        let install = InstallSnapshotFromRequest {
            source: Some(Source::Directory(directory)),
            ..Default::default()
        };
        NodeService::install_snapshot_from(&node, tonic::Request::new(install))
            .await
            .unwrap();
    });
    let aborted = compact(&node).await.unwrap_err();
    assert_eq!(aborted.code(), tonic::Code::Aborted);
    assert!(
        aborted.message().contains("snapshot was installed"),
        "{aborted:?}"
    );
    let health = NodeService::health(&node, tonic::Request::new(HealthRequest {}));
    let health = health.await.unwrap().into_inner();
    assert_eq!((health.wal_generation, health.live_docs), (1, 3));
    assert_eq!(
        served_texts(&node),
        ["row0 common", "row3 common", "row4 common"]
    );
    assert!(!crate::compaction::marker_path(&index_path).exists());

    // The snapshot's generation is partial history: a compaction refuses it
    // by name rather than drop the image.
    let refusal = compact(&node).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
    assert!(refusal.message().contains("preexisting"), "{refusal:?}");
    drop(node);
    remove_shard(&config);
}
