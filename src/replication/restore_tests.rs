//! A started shard while the rows that the last stop kept in its log come
//! back.

use super::live_fixture::{document, health, key, rows_kept_by_a_stop, vector, Shard};
use super::restart_tests::{text, unchanged};
use super::{keyed_request, sync_once, ReplicaCursor};
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::node::{write_shard, NodeConfig, NodeServiceImpl};
use crate::pb::{
    AddVectorsRequest, ApplyWalBindingRequest, CommitReplacementsRequest, CompactShardRequest,
    ConfigureVectorBackendRequest, FlushRequest, GetVectorBackendRequest,
    InstallSnapshotFromRequest,
};

/// Where no analysis server answers.
const NOWHERE: &str = "http://127.0.0.1:1";

/// To put the rows back takes the analysis server. Until it answers, the
/// shard serves its sealed rows, counts the others and takes no write. A
/// stop meanwhile loses nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_without_its_analysis_server_keeps_the_rows_and_takes_no_write() {
    let mut shard = Shard::start("restore-nowhere").await;
    let replica = Shard::start("restore-nowhere-replica").await;
    shard.whole_row(0).await;
    shard.flush().await;
    shard.whole_row(1).await;
    shard.open_row(2).await;
    let end = health(&shard).await.wal_high_watermark;
    assert_eq!(shard.stop().await, 2);
    shard
        .start_again(|config: &mut NodeConfig| config.analysis_addr = Some(NOWHERE.into()))
        .await;

    let late = || keyed_request(vector(2), &key(2)).unwrap();
    let next = keyed_request(document(text(3)), &key(3)).unwrap();
    let client = &mut shard.client;
    let refusals = [
        client.add_vectors(late()).await.unwrap_err(),
        client.add_documents(next).await.unwrap_err(),
        client.flush(FlushRequest {}).await.unwrap_err(),
        client
            .compact_shard(CompactShardRequest::default())
            .await
            .unwrap_err(),
        shard.delete(&[0]).await.unwrap_err(),
    ];
    for refusal in refusals {
        assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
        assert!(refusal.message().contains("2 rows"), "{refusal}");
    }
    assert_eq!(shard.rows_read().await, [0]);
    assert_eq!(shard.counts().await, (2, 3, 3, 0));
    assert_eq!(health(&shard).await.wal_high_watermark, end);
    assert!(!shard.node.has_its_rows(), "a split of the shard waits");
    let backend = shard
        .client
        .get_vector_backend(GetVectorBackendRequest::default());
    assert_eq!(backend.await.unwrap().into_inner().num_vectors, 2);
    let mut limited = shard.node.clone();
    limited.config.slot_limit = Some(2);
    limited.check_slot_limit().unwrap_err();
    limited.config.slot_limit = Some(3);
    limited.check_slot_limit().unwrap();
    let cursor = ReplicaCursor {
        primary: shard.addr.clone(),
        replica: replica.addr.clone(),
        wal_generation: 0,
        clock: 0,
        log_id: String::new(),
        log_earlier: Vec::new(),
    };
    sync_once(&cursor).await.unwrap();
    assert_eq!(replica.counts().await, (1, 1, 1, 0));
    let (_, exported) = shard.export("without-analysis").await;
    assert_eq!((exported.document_rows, exported.unsealed_rows), (1, 2));

    assert_eq!(shard.restart().await, 2);
    shard.add_vector(2).await;
    assert_eq!(shard.counts().await, (3, 3, 3, 0));
    assert_eq!(shard.rows_read().await, [0, 1, 2]);
}

/// Each call that changes the shard brings the rows back before anything
/// else, also when it refuses after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_write_first_brings_the_rows_back() {
    for call in 0..10 {
        let mut shard = Shard::start(&format!("restore-call-{call}")).await;
        shard.open_row(0).await;
        assert_eq!(shard.restart().await, 1);
        assert_eq!(health(&shard).await.bm25_docs, 0);
        let answer = shard.write_nothing(call).await;
        assert_eq!(health(&shard).await.bm25_docs, 1, "{call}: {answer:?}");
    }
}

impl Shard {
    /// The calls that can change a shard, each with an empty request.
    async fn write_nothing(&mut self, call: u32) -> Result<(), tonic::Status> {
        let client = &mut self.client;
        match call {
            0 => {
                let request = ApplyWalBindingRequest::default();
                client.apply_wal_binding(request).await.map(drop)
            }
            1 => {
                let request = CompactShardRequest::default();
                client.compact_shard(request).await.map(drop)
            }
            2 => {
                let request = ConfigureVectorBackendRequest::default();
                client.configure_vector_backend(request).await.map(drop)
            }
            3 => {
                let request = AddVectorsRequest::default();
                let vectors = client.add_vectors(tokio_stream::iter([request]));
                vectors.await.map(drop)
            }
            4 => client.flush(FlushRequest {}).await.map(drop),
            5 => {
                let request = InstallSnapshotFromRequest::default();
                client.install_snapshot_from(request).await.map(drop)
            }
            6 => {
                let documents = client.add_documents(tokio_stream::empty());
                documents.await.map(drop)
            }
            7 => self.delete(&[]).await.map(drop),
            8 => {
                let request = CommitReplacementsRequest::default();
                client.commit_replacements(request).await.map(drop)
            }
            _ => {
                let mapped = client.ingest_mapped(tokio_stream::empty());
                mapped.await.map(drop)
            }
        }
    }
}

/// The next write goes on where a failed attempt stopped. Row 0 has no
/// document, so the rows behind it are a step of their own, and that one
/// fails between its documents and its vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_that_are_half_back_come_back_once() {
    let mut shard = Shard::start("restore-half").await;
    shard.add_vector(0).await;
    shard.whole_row(1).await;
    shard.open_row(2).await;
    assert_eq!(shard.restart().await, 3);
    let index_path = shard.index_path.clone();
    let second = move |_: &NodeServiceImpl| {
        install_at(Point::DocumentsBack, index_path, |_| Err("away".into()));
        Ok(())
    };
    install_at(Point::DocumentsBack, shard.index_path.clone(), second);
    let refusal = shard.delete(&[]).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
    assert_eq!(health(&shard).await.bm25_docs, 2);
    assert_eq!(shard.counts().await, (2, 3, 3, 0));
    shard.add_vector(2).await;
    assert_eq!(shard.counts().await, (3, 3, 3, 0));
    assert_eq!(shard.rows_read().await, [1, 2]);
    for row in 0..3 {
        assert_eq!(shard.slot_of_vector(row).await, Some(row));
    }
}

/// While the rows come back, no other write gets in between them. A snapshot
/// can be taken, and a stop keeps them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_gets_between_the_rows_that_come_back() {
    let mut shard = Shard::start("restore-between").await;
    shard.whole_row(0).await;
    shard.flush().await;
    shard.whole_row(1).await;
    shard.open_row(2).await;
    assert_eq!(shard.restart().await, 2);
    let node = shard.node.clone();
    let repository = shard.index_path.with_extension("repository");
    install_at(Point::DocumentsBack, shard.index_path.clone(), move |_| {
        if node.mutation_gate.try_read().is_ok() {
            return Err("a write could start".into());
        }
        let exported = node.export_snapshot_blocking(&repository).unwrap();
        assert_eq!(exported.manifest.unwrap().unsealed_rows, 2);
        let mut guard = write_shard(&node.state);
        let written = node.apply_batch_locked(&mut guard, vector(7), None);
        match written.map_err(|status| status.code()) {
            Err(tonic::Code::Unavailable) => Ok(()),
            other => Err(format!("a write got in: {other:?}")),
        }
    });
    shard.settle().await;
    assert_eq!(shard.restart().await, 2);

    let node = shard.node.clone();
    let runtime = tokio::runtime::Handle::current();
    install_at(Point::DocumentsBack, shard.index_path.clone(), move |_| {
        let kept = runtime.block_on(rows_kept_by_a_stop(&node));
        assert_eq!(kept, 2);
        Err("the process ended".into())
    });
    shard.delete(&[]).await.unwrap_err();
    shard.start_again(unchanged).await;
    shard.add_vector(2).await;
    assert_eq!(shard.counts().await, (3, 3, 3, 0));
    assert_eq!(shard.rows_read().await, [0, 1, 2]);
}
