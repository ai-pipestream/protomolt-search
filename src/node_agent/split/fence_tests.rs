//! What the fence of a split holds off, and how a write and the drain see
//! each other.

use super::open_row::{add_document, add_vector, assert_drains, tailed, OpenStream};
use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::node::RowPart;
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::{CompactShardRequest, ExportSnapshotRequest, InstallSnapshotFromRequest};

pub(super) fn assert_fenced<T>(answer: Result<T, tonic::Status>, call: &str) {
    let refused = answer.err().unwrap_or_else(|| panic!("{call} was taken"));
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{call}");
    assert!(refused.message().contains("is fenced"), "{call}: {refused}");
}

/// The fence goes up after a stream asked for it and before the shard says
/// that a stream is open. The drain waits for none, and ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_does_not_get_past_a_fence_that_it_has_not_seen() {
    let dir = directory("late-stream");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = Box::leak(Box::new(planned("a", 1)));
    let (mut split, mut client) = tailed(&agent, planned).await;
    let addr = split.source.addr.clone();
    let (runtime, draining) = (tokio::runtime::Handle::current(), agent.clone());
    install_at(Point::IngestAllowed, dir.join("source"), move |_| {
        let drain = assert_drains(&draining, &mut split, ROWS);
        tokio::task::block_in_place(|| runtime.block_on(drain));
        Ok(())
    });
    assert_fenced(add_vector(&mut client, ROWS).await, "a late stream");
    let source = node_health(&addr).await.unwrap();
    assert_eq!((source.num_vectors, source.ingest_active), (ROWS, false));
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The fence of a split ends the last row, whichever part of it is there, and
/// takes no other. A shard that waits for a restart takes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fence_for_new_rows_takes_what_the_last_row_waits_for() {
    let (document, vector) = (Some(RowPart::Document), Some(RowPart::Vector));
    for (documents, vectors, awaited) in [
        (0, 0, None),
        (1, 1, None),
        (1, 0, vector),
        (2, 1, vector),
        (1, 2, document),
    ] {
        let case = format!("{documents} documents, {vectors} vectors");
        let dir = directory(&format!("awaited-{documents}-{vectors}"));
        let served = source(&dir).await;
        let mut client = NodeServiceClient::connect(served.addr).await.unwrap();
        for row in 0..documents {
            add_document(&mut client, ROWS + row).await.unwrap();
        }
        for row in 0..vectors {
            add_vector(&mut client, ROWS + row).await.unwrap();
        }
        served.node.fence_ingest("it moves".to_string());
        let closed = add_document(&mut client, ROWS + documents).await;
        assert_fenced(closed, &case);
        assert_fenced(add_vector(&mut client, ROWS + vectors).await, &case);

        served.node.fence_new_rows("it moves".to_string());
        let mapped = client.ingest_mapped(tokio_stream::empty()).await;
        assert_fenced(mapped, &case);
        let unwanted = match awaited {
            Some(RowPart::Vector) => add_document(&mut client, ROWS + documents).await,
            _ => add_vector(&mut client, ROWS + vectors).await,
        };
        assert_fenced(unwanted, &case);
        let ends = match awaited {
            Some(RowPart::Vector) => add_vector(&mut client, ROWS + vectors).await,
            _ => add_document(&mut client, ROWS + documents).await,
        };
        match awaited {
            Some(_) => ends.unwrap(),
            None => assert_fenced(ends, &case),
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Without its vector the document would stay open, and a client that goes on
/// with the next row would give each later document the vector after its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_document_that_got_past_the_fence_gets_its_vector() {
    // A row that comes after the drain has read the log is for the next one.
    for (point, moved) in [(Point::FlushSynced, false), (Point::FlushSealed, true)] {
        let dir = directory(&format!("awaited-vector-{moved}"));
        let agent = agent_over(&dir, source(&dir).await);
        let planned = planned("a", 1);
        let (mut split, mut client) = tailed(&agent, &planned).await;
        // The drain flushes only when there is something to read.
        add_document(&mut client, ROWS).await.unwrap();
        add_vector(&mut client, ROWS).await.unwrap();
        let stream = OpenStream::to(&split, ROWS + 1).await;
        let (tell, during) = std::sync::mpsc::channel();
        let runtime = tokio::runtime::Handle::current();
        let mut writer = client.clone();
        install_at(point, dir.join("source"), move |_| {
            runtime.block_on(stream.send())?;
            let awaited = runtime.block_on(add_vector(&mut writer, ROWS + 1));
            let next = runtime.block_on(add_vector(&mut writer, ROWS + 2));
            let answers = [awaited, next];
            tell.send(answers).map_err(|error| error.to_string())
        });
        let drained = agent.fence_and_drain(&mut split).await;
        let [awaited, next] = during.recv().unwrap();
        awaited.unwrap();
        assert_fenced(next, "a vector without a document");
        let refused = drained.err().unwrap_or_default();
        assert_eq!(refused.contains("still moved"), moved, "{refused}");
        assert_drains(&agent, &mut split, ROWS + 2).await;
        agent.stop();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The rows of an installed image would be in the retired source alone, and
/// the children cannot follow a log that compaction has rewritten.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fenced_shard_keeps_its_rows_and_its_log() {
    let dir = directory("other-writes");
    let served = source(&dir).await;
    let mut client = NodeServiceClient::connect(served.addr).await.unwrap();
    let directory = dir.join("export").display().to_string();
    let install = InstallSnapshotFromRequest {
        source: Some(Source::Directory(directory.clone())),
        ..Default::default()
    };
    let compact = CompactShardRequest::default();
    served.node.fence_ingest("it moves".to_string());
    // What reads, or puts to disk what is there, goes on.
    let export = ExportSnapshotRequest { directory };
    client.export_snapshot(export).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    let dry_run = CompactShardRequest {
        dry_run: true,
        ..Default::default()
    };
    client.compact_shard(dry_run).await.unwrap();

    let installed = client.install_snapshot_from(install.clone()).await;
    assert_fenced(installed, "an image");
    assert_fenced(client.compact_shard(compact.clone()).await, "a compaction");
    served.node.lift_ingest_fence("it moves");
    client.compact_shard(compact).await.unwrap();
    client.install_snapshot_from(install).await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A compaction builds beside the shard for as long as it takes. The fence
/// can go up meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_that_the_fence_overtakes_leaves_the_log() {
    let dir = directory("overtaken");
    let served = source(&dir).await;
    let mut client = NodeServiceClient::connect(served.addr).await.unwrap();
    let before = client.health(crate::pb::HealthRequest {}).await.unwrap();
    install_at(Point::CaughtUp, dir.join("source"), |node| {
        node.fence_ingest("it moves".to_string());
        Ok(())
    });
    let compact = CompactShardRequest::default();
    assert_fenced(client.compact_shard(compact).await, "a compaction");
    let after = client.health(crate::pb::HealthRequest {}).await.unwrap();
    assert_eq!(after.into_inner(), before.into_inner());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Children built from documents alone have no vector backend, and the plane
/// takes only children that score like their source.
#[tokio::test]
async fn a_fenced_shard_gets_no_vector_backend() {
    let dir = directory("late-backend");
    let config = shard_config(Some(dir.join("source")));
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, _server) = serve_node(node.clone()).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    let backend = || embedded_backend_request(DIM, 4, &shift, &scale);
    node.fence_ingest("it moves".to_string());
    let configured = client.configure_vector_backend(backend()).await;
    assert_fenced(configured, "a backend");
    node.lift_ingest_fence("it moves");
    client.configure_vector_backend(backend()).await.unwrap();
    // It is there, so this changes nothing.
    node.fence_ingest("it moves".to_string());
    let again = client.configure_vector_backend(backend()).await.unwrap();
    assert!(again.into_inner().already_configured);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The shard waits for a restart then, and a split that put its own fence
/// over that one could take both off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_waits_for_a_source_that_is_closed_for_another_reason() {
    let dir = directory("closed-source");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (mut split, _client) = tailed(&agent, &planned).await;
    let node = split.source.node.clone();
    node.fence_ingest("a publication failed".to_string());
    let refused = agent.fence_and_drain(&mut split).await.unwrap_err();
    assert!(refused.contains("a publication failed"), "{refused}");
    assert_eq!(node.ingest_fence().as_deref(), Some("a publication failed"));
    assert!(!split.state.fenced);
    node.lift_ingest_fence("a publication failed");
    for _tick in ["first", "second"] {
        assert_drains(&agent, &mut split, ROWS).await;
    }
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
