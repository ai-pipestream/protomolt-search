//! A shard's catalog records the embedding its vectors came from, at the
//! first seal of vectors. Opening the shard, or installing its snapshot,
//! under another embedding is refused, so stored vectors are never served
//! under a model that did not make them.

#[path = "common/dir.rs"]
mod dir;

use std::path::{Path, PathBuf};

use dir::tempdir;
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{self, embedding, fit_calibration, unit_vectors};
use pipestream_search::node::{segments_root, NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    install_snapshot_from_request, AddDocumentsRequest, AddVectorsRequest, CompactShardRequest,
    FlushRequest, HealthRequest, InstallSnapshotFromRequest,
};
use pipestream_search::segments::SegmentCatalog;
use tonic::transport::Channel;

#[path = "shard_embedding_record/merge_inputs.rs"]
mod merge_inputs;

const DIM: usize = 16;

fn config(path: &Path, model: Option<&str>) -> NodeConfig {
    NodeConfig {
        index_path: Some(path.to_path_buf()),
        wal: true,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        vector_embedding: model.map(|m| embedding(m, DIM)),
        ..Default::default()
    }
}

async fn client(addr: &str) -> NodeServiceClient<Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

async fn configure(c: &mut NodeServiceClient<Channel>) {
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(256, DIM, 0xCA1));
    c.configure_vector_backend(harness::embedded_backend_request(DIM, 4, &shift, &scale))
        .await
        .unwrap();
}

async fn add_documents(c: &mut NodeServiceClient<Channel>, rows: std::ops::Range<usize>) {
    let docs = rows.map(|i| AddDocumentsRequest {
        text: format!("row {i} of the shard"),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    c.add_documents(tokio_stream::iter(docs)).await.unwrap();
}

async fn add_vectors(c: &mut NodeServiceClient<Channel>, model: &str, rows: usize, seed: u64) {
    let batch = AddVectorsRequest {
        vectors: unit_vectors(rows, DIM, seed),
        dim: DIM as u32,
        embedding_model: model.into(),
        ..Default::default()
    };
    harness::add_vectors(c, tokio_stream::iter([batch]))
        .await
        .unwrap();
}

async fn counts(c: &mut NodeServiceClient<Channel>) -> (u64, u64) {
    let health = c.health(HealthRequest {}).await.unwrap().into_inner();
    (health.bm25_docs, health.num_vectors)
}

/// A shard of `model` with four rows of documents and vectors, sealed,
/// and the server stopped.
async fn filled_shard(path: &Path, model: &str) {
    let (addr, server) = harness::start_empty_node(config(path, Some(model))).await;
    let mut c = client(&addr).await;
    configure(&mut c).await;
    add_documents(&mut c, 0..4).await;
    add_vectors(&mut c, model, 4, 1).await;
    c.flush(FlushRequest {}).await.unwrap();
    assert_eq!(counts(&mut c).await, (4, 4));
    stop(server).await;
}

async fn stop<T>(server: tokio::task::JoinHandle<T>) {
    server.abort();
    let _ = server.await;
}

fn open_error(path: &Path, model: Option<&str>) -> String {
    match NodeServiceImpl::open(config(path, model), None) {
        Ok(_) => panic!("the open under {model:?} succeeded"),
        Err(error) => error,
    }
}

fn shard(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}.tv"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_under_another_model_is_refused_naming_both() {
    let dir = tempdir("restart-other");
    let path = shard(&dir, "one");
    filled_shard(&path, "model-a").await;
    let error = open_error(&path, Some("model-b"));
    assert!(
        error.contains("model-a") && error.contains("model-b") && error.contains("rebuild"),
        "{error}"
    );
    // The refusal left the shard as it was: under its own model it opens
    // and serves every row.
    let (addr, server) = harness::start_opened_node(config(&path, Some("model-a"))).await;
    assert_eq!(counts(&mut client(&addr).await).await, (4, 4));
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_stating_no_model_does_not_open_a_shard_with_vectors() {
    let dir = tempdir("restart-none");
    let path = shard(&dir, "one");
    filled_shard(&path, "model-a").await;
    let error = open_error(&path, None);
    assert!(
        error.contains("model-a")
            && error.contains("no embedding")
            && error.contains(&*path.to_string_lossy()),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyword_only_shard_records_no_model_and_opens_under_any() {
    let dir = tempdir("keyword-only");
    let path = shard(&dir, "one");
    let (addr, server) = harness::start_empty_node(config(&path, Some("model-a"))).await;
    let mut c = client(&addr).await;
    add_documents(&mut c, 0..3).await;
    c.flush(FlushRequest {}).await.unwrap();
    stop(server).await;
    let catalog = SegmentCatalog::open(segments_root(&path)).unwrap();
    assert!(catalog.snapshot().manifest().embedding.is_none());
    drop(catalog);
    for model in [None, Some("model-b")] {
        let (addr, server) = harness::start_opened_node(config(&path, model)).await;
        assert_eq!(counts(&mut client(&addr).await).await.0, 3, "{model:?}");
        stop(server).await;
    }
}

/// The seal records the model before the first vector segment publishes.
/// A crash in between leaves a record and no rows: the shard reopens under
/// the recorded model and takes its first vectors, and under another model
/// it is refused like any recorded shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_between_the_record_and_the_first_vectors() {
    let dir = tempdir("crash-window");
    let path = shard(&dir, "one");
    let catalog = SegmentCatalog::open(segments_root(&path)).unwrap();
    catalog
        .publish_embedding(&embedding("model-a", DIM))
        .unwrap();
    drop(catalog);
    let error = open_error(&path, Some("model-b"));
    assert!(
        error.contains("model-a") && error.contains("model-b"),
        "{error}"
    );
    let (addr, server) = harness::start_opened_node(config(&path, Some("model-a"))).await;
    let mut c = client(&addr).await;
    configure(&mut c).await;
    add_documents(&mut c, 0..2).await;
    add_vectors(&mut c, "model-a", 2, 3).await;
    c.flush(FlushRequest {}).await.unwrap();
    assert_eq!(counts(&mut c).await, (2, 2));
    stop(server).await;
    let (addr, server) = harness::start_opened_node(config(&path, Some("model-a"))).await;
    assert_eq!(counts(&mut client(&addr).await).await, (2, 2));
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_of_another_model_does_not_install() {
    let dir = tempdir("install-other");
    let (addr, _source) =
        harness::start_empty_node(config(&shard(&dir, "source"), Some("model-a"))).await;
    let mut c = client(&addr).await;
    configure(&mut c).await;
    add_documents(&mut c, 0..4).await;
    add_vectors(&mut c, "model-a", 4, 1).await;
    c.flush(FlushRequest {}).await.unwrap();
    let (receiver, _r) =
        harness::start_empty_node(config(&shard(&dir, "receiver"), Some("model-b"))).await;
    let mut r = client(&receiver).await;
    let refused = r
        .install_snapshot_from(InstallSnapshotFromRequest {
            source: Some(install_snapshot_from_request::Source::PeerAddr(
                addr.clone(),
            )),
            ..Default::default()
        })
        .await
        .expect_err("an image of model-a on a model-b shard");
    assert!(
        refused.message().contains("model-a") && refused.message().contains("model-b"),
        "{}",
        refused.message()
    );
    assert_eq!(counts(&mut r).await, (0, 0));
    let (same, _s) = harness::start_empty_node(config(&shard(&dir, "same"), Some("model-a"))).await;
    let mut s = client(&same).await;
    s.install_snapshot_from(InstallSnapshotFromRequest {
        source: Some(install_snapshot_from_request::Source::PeerAddr(
            addr.clone(),
        )),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(counts(&mut s).await, (4, 4));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compacted_shard_keeps_its_record() {
    let dir = tempdir("compacted");
    let path = shard(&dir, "one");
    let (addr, server) = harness::start_empty_node(config(&path, Some("model-a"))).await;
    let mut c = client(&addr).await;
    configure(&mut c).await;
    add_documents(&mut c, 0..4).await;
    add_vectors(&mut c, "model-a", 4, 1).await;
    c.flush(FlushRequest {}).await.unwrap();
    add_documents(&mut c, 4..6).await;
    add_vectors(&mut c, "model-a", 2, 2).await;
    c.flush(FlushRequest {}).await.unwrap();
    let work = dir.join("work");
    std::fs::create_dir_all(&work).unwrap();
    c.compact_shard(CompactShardRequest {
        work_dir: work.display().to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
    c.flush(FlushRequest {}).await.unwrap();
    stop(server).await;
    let error = open_error(&path, Some("model-b"));
    assert!(
        error.contains("model-a") && error.contains("model-b"),
        "{error}"
    );
    let (addr, server) = harness::start_opened_node(config(&path, Some("model-a"))).await;
    assert_eq!(counts(&mut client(&addr).await).await, (6, 6));
    stop(server).await;
}

/// Vectors an orderly stop kept in the log, behind a catalog that seals
/// none, came from the model the log names: the next start under another
/// model, or none, is refused, and under that model it serves them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vectors_a_stop_kept_in_the_log_keep_their_model() {
    let dir = tempdir("kept-vectors");
    let path = shard(&dir, "one");
    let node = NodeServiceImpl::open(config(&path, Some("model-a")), None).unwrap();
    let (addr, server) = harness::serve_node(node.clone()).await;
    let mut c = client(&addr).await;
    configure(&mut c).await;
    add_documents(&mut c, 0..3).await;
    add_vectors(&mut c, "model-a", 2, 5).await;
    let last = node.flush_before_exit().await;
    assert!(last.kept.is_ok(), "{:?}", last.kept);
    assert_eq!(last.unsealed, 3);
    stop(server).await;
    drop((c, last, node));
    for (model, named) in [(Some("model-b"), "model-b"), (None, "no embedding")] {
        let error = open_error(&path, model);
        assert!(
            error.contains("model-a") && error.contains(named) && error.contains("kept"),
            "{model:?}: {error}"
        );
    }
    let node = NodeServiceImpl::open(config(&path, Some("model-a")), None).unwrap();
    if let Some(back) = node.spawn_row_restoration() {
        back.await.unwrap();
    }
    let (addr, server) = harness::serve_node(node).await;
    assert_eq!(counts(&mut client(&addr).await).await.1, 2);
    stop(server).await;
}

/// Vector settings made, documents only written: the shard holds no vector,
/// records no model and opens under any, as a shard without settings does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_with_vector_settings_and_words_only_opens_under_any_model() {
    let dir = tempdir("settings-words-only");
    let path = shard(&dir, "one");
    let (addr, server) = harness::start_empty_node(config(&path, Some("model-a"))).await;
    let mut c = client(&addr).await;
    configure(&mut c).await;
    add_documents(&mut c, 0..3).await;
    c.flush(FlushRequest {}).await.unwrap();
    add_documents(&mut c, 3..5).await;
    stop(server).await;
    let catalog = SegmentCatalog::open(segments_root(&path)).unwrap();
    assert!(catalog.snapshot().manifest().embedding.is_none());
    drop(catalog);
    for model in [Some("model-b"), None, Some("model-a")] {
        let (addr, server) = harness::start_opened_node(config(&path, model)).await;
        assert_eq!(counts(&mut client(&addr).await).await.0, 3, "{model:?}");
        stop(server).await;
    }
}

/// A compaction of a shard with vector settings and words only records no
/// model, under a stated model or none, and the shard opens under any.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compacted_shard_with_words_only_records_no_model() {
    let dir = tempdir("compacted-words-only");
    for (name, stated) in [("stated", Some("model-a")), ("none", None)] {
        let path = shard(&dir, name);
        let (addr, server) = harness::start_empty_node(config(&path, stated)).await;
        let mut c = client(&addr).await;
        configure(&mut c).await;
        for rows in [0..3, 3..5] {
            add_documents(&mut c, rows).await;
            c.flush(FlushRequest {}).await.unwrap();
        }
        let work = dir.join(format!("work-{name}"));
        std::fs::create_dir_all(&work).unwrap();
        let compact = CompactShardRequest {
            work_dir: work.display().to_string(),
            ..Default::default()
        };
        c.compact_shard(compact).await.unwrap();
        stop(server).await;
        let catalog = SegmentCatalog::open(segments_root(&path)).unwrap();
        assert!(
            catalog.snapshot().manifest().embedding.is_none(),
            "{stated:?}"
        );
        drop(catalog);
        for model in [Some("model-b"), None] {
            let (addr, server) = harness::start_opened_node(config(&path, model)).await;
            assert_eq!(
                counts(&mut client(&addr).await).await.0,
                5,
                "{stated:?} {model:?}"
            );
            stop(server).await;
        }
    }
}

/// A damaged record keeps the shard shut, under its own model too: which
/// model made its vectors can't be read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_record_keeps_the_shard_shut() {
    let dir = tempdir("damaged-record");
    let path = shard(&dir, "one");
    filled_shard(&path, "model-a").await;
    let root = segments_root(&path);
    let mut manifest = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    manifest.embedding.as_mut().unwrap().protobuf[0] ^= 1;
    let written = SegmentCatalog::manifest_path(&root);
    pipestream_search::segments::write_manifest_file(&written, &manifest).unwrap();
    let error = open_error(&path, Some("model-a"));
    assert!(error.contains("embedding checksum mismatch"), "{error}");
}

/// Take the record out of a shard's catalog, as a shard sealed before
/// shards recorded the model has none.
fn without_record(path: &Path) {
    let root = segments_root(path);
    let mut manifest = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    assert!(manifest.embedding.take().is_some());
    pipestream_search::segments::write_manifest_file(
        &SegmentCatalog::manifest_path(&root),
        &manifest,
    )
    .unwrap();
}

/// A shard with vectors and no record does not open, under any model or
/// none: which model made its vectors cannot be shown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_with_vectors_and_no_record_does_not_open() {
    let dir = tempdir("no-record");
    let path = shard(&dir, "one");
    filled_shard(&path, "model-a").await;
    without_record(&path);
    // Nor does its log name one, as a log from before the record.
    let wal = pipestream_search::wal::wal_dir(&path);
    let (_, generation) = pipestream_search::wal::latest_gen(&wal).unwrap().unwrap();
    let mut log = pipestream_search::wal::read_manifest(&generation).unwrap();
    log.vector_embedding.clear();
    pipestream_search::wal::write_manifest(&generation, &log).unwrap();
    for model in [Some("model-a"), Some("model-b"), None] {
        let error = open_error(&path, model);
        assert!(
            error.contains("records no embedding") && error.contains(&*path.to_string_lossy()),
            "{model:?}: {error}"
        );
    }
}

/// An image with vectors and no record installs nowhere, also on a shard
/// of the model that made them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_with_vectors_and_no_record_does_not_install() {
    let dir = tempdir("install-no-record");
    let source = shard(&dir, "source");
    let (addr, _source) = harness::start_empty_node(config(&source, Some("model-a"))).await;
    let mut c = client(&addr).await;
    configure(&mut c).await;
    add_documents(&mut c, 0..4).await;
    add_vectors(&mut c, "model-a", 4, 1).await;
    c.flush(FlushRequest {}).await.unwrap();
    without_record(&source);
    let (receiver, _r) =
        harness::start_empty_node(config(&shard(&dir, "receiver"), Some("model-a"))).await;
    let mut r = client(&receiver).await;
    let refused = r
        .install_snapshot_from(InstallSnapshotFromRequest {
            source: Some(install_snapshot_from_request::Source::PeerAddr(addr)),
            ..Default::default()
        })
        .await
        .expect_err("an image with vectors and no record");
    assert!(
        refused.message().contains("records no embedding"),
        "{}",
        refused.message()
    );
    assert_eq!(counts(&mut r).await, (0, 0));
}
