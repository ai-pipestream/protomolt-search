//! `record-embedding` on shards built before shards recorded the embedding
//! their vectors came from: the operator names it, with the node stopped,
//! on every copy.

#[path = "common/dir.rs"]
mod dir;

use std::path::{Path, PathBuf};

use dir::tempdir;
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{self, embedding, fit_calibration, unit_vectors};
use pipestream_search::node::{segments_root, NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, FlushRequest, HealthRequest, VectorBitmapRequest,
};
use pipestream_search::segments::{
    write_manifest_file, OfflineRecord, RecordedEmbedding, SegmentCatalog,
};
use tonic::transport::Channel;

const DIM: usize = 16;

/// The tests here look at the host's processes, and a child that another
/// test of this program starts holds its files between its fork and exec.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn one_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
    ONE_AT_A_TIME.lock().await
}

/// Record `embedding`, stored at its full width, looking at this host's
/// processes.
fn record_embedding_offline(
    path: &Path,
    embedding: &pipestream_search::pb::VectorEmbedding,
) -> Result<RecordedEmbedding, String> {
    let request = OfflineRecord {
        embedding,
        stored_dims: embedding.dims,
        proc_root: Path::new("/proc"),
        replaces: None,
    };
    pipestream_search::segments::record_embedding_offline(path, request)
        .map(|recording| recording.outcome)
}

fn config(path: &Path, model: &str) -> NodeConfig {
    NodeConfig {
        index_path: Some(path.to_path_buf()),
        wal: true,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        vector_embedding: Some(embedding(model, DIM)),
        ..Default::default()
    }
}

async fn client(addr: &str) -> NodeServiceClient<Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

async fn stop<T>(server: tokio::task::JoinHandle<T>) {
    server.abort();
    let _ = server.await;
}

/// A sealed shard of four rows made under `model`, stopped, with the record
/// taken out of its catalog and its log: a shard as built before shards
/// recorded the embedding.
async fn old_shard(path: &Path, model: &str) {
    let (addr, server) = harness::start_empty_node(config(path, model)).await;
    let mut c = client(&addr).await;
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(256, DIM, 0xCA1));
    c.configure_vector_backend(harness::embedded_backend_request(DIM, 4, &shift, &scale))
        .await
        .unwrap();
    let docs = (0..4).map(|i| AddDocumentsRequest {
        text: format!("row {i} of the shard"),
        analysis: Some(body_spec()),
        ..Default::default()
    });
    c.add_documents(tokio_stream::iter(docs)).await.unwrap();
    let batch = AddVectorsRequest {
        vectors: unit_vectors(4, DIM, 1),
        dim: DIM as u32,
        embedding_model: model.into(),
        ..Default::default()
    };
    harness::add_vectors(&c, tokio_stream::iter([batch]))
        .await
        .unwrap();
    c.flush(FlushRequest {}).await.unwrap();
    stop(server).await;
    let root = segments_root(path);
    let mut manifest = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    manifest.embedding = None;
    write_manifest_file(&SegmentCatalog::manifest_path(&root), &manifest).unwrap();
    let wal = pipestream_search::wal::wal_dir(path);
    let (_, generation) = pipestream_search::wal::latest_gen(&wal).unwrap().unwrap();
    let mut log = pipestream_search::wal::read_manifest(&generation).unwrap();
    log.vector_embedding.clear();
    pipestream_search::wal::write_manifest(&generation, &log).unwrap();
}

fn shard(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}.tv"))
}

fn open_error(path: &Path, model: &str) -> String {
    match NodeServiceImpl::open(config(path, model), None) {
        Ok(_) => panic!("the open under {model} succeeded"),
        Err(error) => error,
    }
}

async fn vector_count(addr: &str) -> u64 {
    let mut c = client(addr).await;
    c.health(HealthRequest {})
        .await
        .unwrap()
        .into_inner()
        .num_vectors
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_shard_opens_once_its_model_is_recorded() {
    let _one = one_at_a_time().await;
    let dir = tempdir("old-shard");
    let path = shard(&dir, "one");
    old_shard(&path, "model-a").await;
    let error = open_error(&path, "model-a");
    assert!(
        error.contains("records no embedding") && error.contains("record-embedding"),
        "{error}"
    );
    assert_eq!(
        record_embedding_offline(&path, &embedding("model-a", DIM)),
        Ok(RecordedEmbedding::Recorded)
    );
    assert_eq!(
        record_embedding_offline(&path, &embedding("model-a", DIM)),
        Ok(RecordedEmbedding::AlreadyRecorded)
    );
    let error = open_error(&path, "model-b");
    assert!(
        error.contains("model-a") && error.contains("model-b"),
        "{error}"
    );
    let (addr, server) = harness::start_opened_node(config(&path, "model-a")).await;
    assert_eq!(vector_count(&addr).await, 4);
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_holding_a_shard_file_is_refused() {
    let _one = one_at_a_time().await;
    let dir = tempdir("held");
    let path = shard(&dir, "one");
    old_shard(&path, "model-a").await;
    let held = SegmentCatalog::manifest_path(&segments_root(&path));
    let mut holder = std::process::Command::new("sleep")
        .arg("60")
        .stdin(std::fs::File::open(&held).unwrap())
        .spawn()
        .unwrap();
    let refused = record_embedding_offline(&path, &embedding("model-a", DIM));
    holder.kill().unwrap();
    holder.wait().unwrap();
    let error = refused.unwrap_err();
    assert!(
        error.contains(&format!("process {} (sleep)", holder.id())),
        "{error}"
    );
    let manifest = SegmentCatalog::read_manifest(&segments_root(&path))
        .unwrap()
        .unwrap();
    assert!(manifest.embedding.is_none());
    assert_eq!(
        record_embedding_offline(&path, &embedding("model-a", DIM)),
        Ok(RecordedEmbedding::Recorded)
    );
}

/// Each copy takes the command on its own. Copies recorded under different
/// names never serve one model together: a node of the other model refuses
/// to open the copy, and a search naming the other model is refused by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copies_recorded_under_different_models_do_not_serve_together() {
    let _one = one_at_a_time().await;
    let dir = tempdir("copies");
    let (first, second) = (shard(&dir, "first"), shard(&dir, "second"));
    old_shard(&first, "model-a").await;
    old_shard(&second, "model-a").await;
    record_embedding_offline(&first, &embedding("model-a", DIM)).unwrap();
    record_embedding_offline(&second, &embedding("model-b", DIM)).unwrap();
    let error = open_error(&second, "model-a");
    assert!(
        error.contains("model-a") && error.contains("model-b"),
        "{error}"
    );
    let (addr, server) = harness::start_opened_node(config(&second, "model-b")).await;
    let refused = client(&addr)
        .await
        .resolve_vector_bitmap(VectorBitmapRequest {
            field: "vector".into(),
            embedding_model: "model-a".into(),
            visibility: None,
        })
        .await
        .expect_err("a search naming model-a on the model-b copy");
    assert!(
        refused.message().contains("model-a"),
        "{}",
        refused.message()
    );
    stop(server).await;
    let (addr, server) = harness::start_opened_node(config(&first, "model-a")).await;
    assert_eq!(vector_count(&addr).await, 4);
    stop(server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_naming_another_model_is_refused() {
    let _one = one_at_a_time().await;
    let dir = tempdir("log-names");
    let path = shard(&dir, "one");
    old_shard(&path, "model-a").await;
    let wal = pipestream_search::wal::wal_dir(&path);
    let (_, generation) = pipestream_search::wal::latest_gen(&wal).unwrap().unwrap();
    let mut log = pipestream_search::wal::read_manifest(&generation).unwrap();
    log.vector_embedding = prost::Message::encode_to_vec(&embedding("model-a", DIM));
    pipestream_search::wal::write_manifest(&generation, &log).unwrap();
    let error = record_embedding_offline(&path, &embedding("model-b", DIM)).unwrap_err();
    assert!(
        error.contains("log") && error.contains("model-a") && error.contains("model-b"),
        "{error}"
    );
    assert_eq!(
        record_embedding_offline(&path, &embedding("model-a", DIM)),
        Ok(RecordedEmbedding::Recorded)
    );
}

/// A process that has a file of the shard open is seen by the file's real path, also
/// when the operator names the shard over a link, or its segments lie on another disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_is_seen_when_the_shard_is_reached_over_a_link() {
    let _one = one_at_a_time().await;
    let dir = tempdir("linked");
    let real = shard(&dir, "one");
    old_shard(&real, "model-a").await;
    let link = dir.join("link");
    std::os::unix::fs::symlink(real.parent().unwrap(), &link).unwrap();
    let over_link = link.join(real.file_name().unwrap());
    let elsewhere = dir.join("elsewhere");
    let aside = dir.join("aside");
    std::fs::create_dir_all(&aside).unwrap();
    let part_linked = aside.join("one.tv");
    std::fs::rename(segments_root(&real), &elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, segments_root(&real)).unwrap();
    std::os::unix::fs::symlink(&elsewhere, segments_root(&part_linked)).unwrap();
    for index in [&over_link, &part_linked] {
        let mut holder = std::process::Command::new("sleep")
            .arg("60")
            .stdin(std::fs::File::open(SegmentCatalog::manifest_path(&elsewhere)).unwrap())
            .spawn()
            .unwrap();
        let refused = record_embedding_offline(index, &embedding("model-a", DIM));
        holder.kill().unwrap();
        holder.wait().unwrap();
        let error = refused.expect_err("a process has the manifest open");
        assert!(
            error.contains(&format!("process {} (sleep)", holder.id())),
            "{error}"
        );
    }
}

/// A shard whose field is bound to a model takes no other name, though neither its
/// catalog nor its log records one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_binding_naming_another_model_is_refused() {
    let _one = one_at_a_time().await;
    use pipestream_search::pb::{ApplyWalBindingRequest, MappedVectorBinding};
    let dir = tempdir("bound");
    let path = shard(&dir, "one");
    let (addr, server) = harness::start_empty_node(config(&path, "model-a")).await;
    let fingerprint = "a".repeat(64);
    client(&addr)
        .await
        .apply_wal_binding(ApplyWalBindingRequest {
            plan_fingerprint: fingerprint.clone(),
            body_path: "body".into(),
            vector_binding: prost::Message::encode_to_vec(&MappedVectorBinding {
                format_version: 2,
                field: "vector".into(),
                source_path: "embedding".into(),
                declared_dimensions: DIM as u32,
                plan_fingerprint: fingerprint,
                embedding: Some(embedding("model-a", DIM)),
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    stop(server).await;
    old_shard(&path, "model-a").await;
    let error = record_embedding_offline(&path, &embedding("model-b", DIM)).unwrap_err();
    assert!(
        error.contains("field binding") && error.contains("model-a") && error.contains("model-b"),
        "{error}"
    );
    assert_eq!(
        record_embedding_offline(&path, &embedding("model-a", DIM)),
        Ok(RecordedEmbedding::Recorded)
    );
}

/// Asks [`waits_when_asked`] to wait this many seconds.
const WAIT: &str = "RECORD_EMBEDDING_TEST_WAIT";

/// Nothing, unless asked to wait: then this program holds itself mapped as
/// long as a test needs a process to look at.
#[test]
fn waits_when_asked() {
    if let Ok(seconds) = std::env::var(WAIT) {
        std::thread::sleep(std::time::Duration::from_secs(seconds.parse().unwrap()));
    }
}

/// A node maps its segments and can close their files: the mapping alone counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_that_only_maps_a_shard_file_is_refused() {
    let _one = one_at_a_time().await;
    let dir = tempdir("mapped");
    let path = shard(&dir, "one");
    old_shard(&path, "model-a").await;
    // The loader maps the program it runs and keeps no file open. This test
    // program runs under any name (a system tool may not: a multi-call one
    // ends at once under a name it doesn't know), and waits when asked.
    let program = segments_root(&path).join("holder");
    std::fs::copy(std::env::current_exe().unwrap(), &program).unwrap();
    let mut holder = std::process::Command::new(&program)
        .args(["--exact", "waits_when_asked", "--test-threads=1"])
        .env(WAIT, "60")
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    // Until the program is mapped there is nothing to see.
    let maps = format!("/proc/{}/maps", holder.id());
    let named = program.to_string_lossy().into_owned();
    let mapped = || std::fs::read_to_string(&maps).is_ok_and(|text| text.contains(&named));
    let start = std::time::Instant::now();
    while !mapped() && start.elapsed() < std::time::Duration::from_secs(5) {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(mapped(), "the holder never mapped {named}");
    let refused = record_embedding_offline(&path, &embedding("model-a", DIM));
    holder.kill().unwrap();
    holder.wait().unwrap();
    let error = refused.unwrap_err();
    assert!(
        error.contains(&format!("process {}", holder.id())),
        "{error}"
    );
}

/// A compaction builds its outputs from the log, with the vectors that were never
/// flushed: a name under which a node wrote those is not corrected any more. One that
/// only moved the shard's old vectors leaves the record the operator's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_is_not_replaced_once_a_compaction_took_in_new_vectors() {
    let _one = one_at_a_time().await;
    let dir = tempdir("compacted");
    for adds_a_row in [false, true] {
        let path = shard(&dir, if adds_a_row { "added" } else { "moved" });
        old_shard(&path, "model-a").await;
        record_embedding_offline(&path, &embedding("model-x", DIM)).unwrap();
        let (addr, server) = harness::start_opened_node(config(&path, "model-x")).await;
        let mut c = client(&addr).await;
        if adds_a_row {
            let doc = AddDocumentsRequest {
                text: "a row under the wrong name".into(),
                analysis: Some(body_spec()),
                ..Default::default()
            };
            c.add_documents(tokio_stream::iter([doc])).await.unwrap();
            let batch =
                AddVectorsRequest::vectors_only(unit_vectors(1, DIM, 2), DIM as u32, "model-x");
            harness::add_vectors(&c, tokio_stream::iter([batch]))
                .await
                .unwrap();
        }
        let compact = pipestream_search::pb::CompactShardRequest::default();
        c.compact_shard(compact).await.unwrap();
        stop(server).await;
        let corrected = pipestream_search::segments::record_embedding_offline(
            &path,
            OfflineRecord {
                embedding: &embedding("model-a", DIM),
                stored_dims: DIM as u32,
                proc_root: Path::new("/proc"),
                replaces: Some("model-x"),
            },
        );
        match adds_a_row {
            false => assert_eq!(corrected.unwrap().outcome, RecordedEmbedding::Recorded),
            true => {
                let error = corrected.unwrap_err();
                assert!(error.contains("a node saved"), "{error}");
            }
        }
    }
}
