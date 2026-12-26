//! `examples/court_ingest` end to end on a small made-up fixture: 320
//! chunks of eight opinions at eight dimensions, ingested into two shards
//! by the local path (in-process nodes, persisted, then reopened) and by
//! the remote path (`--nodes`, against in-process nodes, with equal
//! shards and with split points and small ingest blocks). Each run is
//! checked for its row count, its ids, the stored text and lineage, and
//! each stored vector, read back component by component, with the span of
//! text each vector covers: its chunk's whole text.
//!
//! The tool runs as a subprocess, built by this test with the same cargo.
//! Analysis is the in-repo mock: the local path is given a sidecar binary
//! that does not exist and `--allow-mock`, the remote path the mock's
//! address. Nothing here reads the court corpus or reaches a cluster.

use std::path::{Path, PathBuf};
use std::process::Command;

use pipestream_search::demo::court::{Chunk, EmbeddingWriter};
use pipestream_search::harness::{self, mock_analysis};
use pipestream_search::node::{segments_root, NodeConfig};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{ExactVectorRescoreRequest, GetDocumentsRequest, HealthRequest};
use pipestream_search::postings::Bm25Index;
use pipestream_search::segments::OpenedSegmentSet;

#[path = "court_ingest_fixture/model_record.rs"]
mod model_record;
use model_record::write_record;
#[path = "court_ingest_fixture/backend.rs"]
mod backend;
#[path = "court_ingest_fixture/resume.rs"]
mod resume;
#[path = "court_ingest_fixture/resume_skip.rs"]
mod resume_skip;
#[path = "court_ingest_fixture/skip.rs"]
mod skip;

const DIM: usize = 8;
const MODEL: &str = "fixture-model";
/// Rows in the fixture. The tool fits its calibration on every 37th row
/// (local path) or every 300th (remote path), and a fit needs two rows.
const ROWS: usize = 320;
/// Chunks per opinion.
const PER_OPINION: usize = 40;
/// The words a chunk's text is drawn from.
const WORDS: [&str; 8] = [
    "appeal", "court", "judgment", "petition", "review", "agency", "order", "denied",
];

/// Row `i`'s (opinion, cluster, ordinal, text), in file order.
fn row(i: usize) -> (u64, u64, u32, String) {
    let opinion = 11 + (i / PER_OPINION) as u64;
    let text = format!(
        "chunk {i} of opinion {opinion}: the {} {} was {}",
        WORDS[i % 8],
        WORDS[(i / 8) % 8],
        WORDS[(i / 64) % 8]
    );
    (opinion, opinion + 90, (i % PER_OPINION) as u32, text)
}

/// Row `i`'s vector: distinct, non-zero components, exact in f32.
fn vector(i: usize) -> Vec<f32> {
    (0..DIM).map(|j| (i * DIM + j + 1) as f32 / 64.0).collect()
}

/// The chunks as the tool reads them, with lineage spans laid end to end
/// inside each opinion.
fn chunks() -> Vec<Chunk> {
    let mut offset = std::collections::HashMap::new();
    (0..ROWS)
        .map(row)
        .enumerate()
        .map(|(i, (opinion_id, cluster_id, ordinal, text))| {
            let start = offset.entry(opinion_id).or_insert(0u32);
            let span_start = *start;
            *start += text.len() as u32 + 1;
            Chunk {
                chunk_id: i as u64,
                opinion_id,
                cluster_id,
                span_start,
                span_end: span_start + text.len() as u32,
                ordinal,
                src_line: opinion_id,
                text,
            }
        })
        .collect()
}

/// Write `chunks.ndjson` and `embeddings.bin` under `dir`.
fn write_fixture(dir: &Path) {
    write_fixture_without(dir, None);
}

/// Write the fixture, leaving row `skip`'s embedding out of
/// `embeddings.bin` when it is given.
fn write_fixture_without(dir: &Path, skip: Option<usize>) {
    write_fixture_lacking(dir, None, skip);
}

/// Write the fixture, leaving row `chunk`'s chunk out of `chunks.ndjson`
/// and row `skip`'s embedding out of `embeddings.bin` when given.
fn write_fixture_lacking(dir: &Path, chunk: Option<usize>, skip: Option<usize>) {
    let lines: String = chunks()
        .iter()
        .enumerate()
        .filter(|(i, _)| chunk != Some(*i))
        .map(|(_, chunk)| serde_json::to_string(chunk).unwrap() + "\n")
        .collect();
    std::fs::write(dir.join("chunks.ndjson"), lines).unwrap();
    let file = std::fs::File::create(dir.join("embeddings.bin")).unwrap();
    let mut writer = EmbeddingWriter::create(file, DIM as u32).unwrap();
    for (i, (opinion_id, _, ordinal, _)) in (0..ROWS).map(row).enumerate() {
        if skip == Some(i) {
            continue;
        }
        writer.write(opinion_id, ordinal, &vector(i)).unwrap();
    }
    writer.finish().unwrap();
}

/// Write the fixture with row `chunk`'s chunk twice in `chunks.ndjson`
/// and row `embedding`'s embedding twice in `embeddings.bin`, when given.
fn write_fixture_repeating(dir: &Path, chunk: Option<usize>, embedding: Option<usize>) {
    let mut lines = String::new();
    for (i, row_chunk) in chunks().iter().enumerate() {
        let line = serde_json::to_string(row_chunk).unwrap() + "\n";
        lines.push_str(&line);
        if chunk == Some(i) {
            lines.push_str(&line);
        }
    }
    std::fs::write(dir.join("chunks.ndjson"), lines).unwrap();
    let file = std::fs::File::create(dir.join("embeddings.bin")).unwrap();
    let mut writer = EmbeddingWriter::create(file, DIM as u32).unwrap();
    for (i, (opinion_id, _, ordinal, _)) in (0..ROWS).map(row).enumerate() {
        writer.write(opinion_id, ordinal, &vector(i)).unwrap();
        if embedding == Some(i) {
            writer.write(opinion_id, ordinal, &vector(i + 1)).unwrap();
        }
    }
    writer.finish().unwrap();
}

/// A fresh directory under the cargo test temp dir.
fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("court-ingest-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Build `examples/court_ingest` with this test's cargo and profile and
/// return the path cargo reports for it.
fn court_ingest_bin() -> PathBuf {
    let mut build = Command::new(env!("CARGO"));
    build.current_dir(env!("CARGO_MANIFEST_DIR")).args([
        "build",
        "--example",
        "court_ingest",
        "--message-format=json",
    ]);
    if !cfg!(debug_assertions) {
        build.arg("--release");
    }
    let out = build.output().expect("run cargo build");
    assert!(
        out.status.success(),
        "cargo build --example court_ingest failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|msg| msg["target"]["name"] == "court_ingest")
        .find_map(|msg| msg["executable"].as_str().map(PathBuf::from))
        .expect("cargo reported no court_ingest executable")
}

/// Run the tool with `args` plus the fixture files; fail with its output
/// when it exits non-zero.
fn run_court_ingest(dir: &Path, args: &[String]) {
    let out = court_ingest_output(dir, args);
    assert!(
        out.status.success(),
        "court_ingest {args:?} failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Run the tool with `args` plus the fixture files, expect it to fail,
/// and return its stderr.
fn court_ingest_failure(dir: &Path, args: &[String]) -> String {
    let out = court_ingest_output(dir, args);
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        !out.status.success(),
        "court_ingest {args:?} succeeded on a broken fixture:\nstdout:\n{}\nstderr:\n{stderr}",
        String::from_utf8_lossy(&out.stdout)
    );
    stderr
}

/// The tool's output for `args` plus the fixture files, set up as TurboVec
/// unless `args` name a vector backend.
fn court_ingest_output(dir: &Path, args: &[String]) -> std::process::Output {
    let mut args = args.to_vec();
    if !args.iter().any(|a| a.starts_with("--vector-backend=")) {
        args.push("--vector-backend=turbovec".into());
    }
    court_ingest_raw(dir, &args)
}

/// The tool's output for exactly `args` plus the fixture files.
fn court_ingest_raw(dir: &Path, args: &[String]) -> std::process::Output {
    Command::new(court_ingest_bin())
        .arg(format!("--chunks={}", dir.join("chunks.ndjson").display()))
        .arg(format!(
            "--embeddings={}",
            dir.join("embeddings.bin").display()
        ))
        .args(args)
        .output()
        .expect("run court_ingest")
}

/// A node config for one fixture shard: the stated embedding, mock
/// analysis, the shard's first id and its index path.
fn shard_config(analysis: &str, first_id: u64, index_path: PathBuf) -> NodeConfig {
    NodeConfig {
        slot_offset: first_id,
        index_path: Some(index_path),
        analysis_addr: Some(analysis.to_string()),
        ..harness::stated_embedding(MODEL, DIM)
    }
}

/// The shard at `addr` holds rows `ids` of the fixture: that many
/// documents and vectors, each document with its chunk's text and
/// lineage, and each vector equal to the fixture's in every component.
async fn check_shard(addr: &str, ids: std::ops::Range<u64>) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    let rows = ids.end - ids.start;
    assert_eq!(
        (health.bm25_docs, health.num_vectors),
        (rows, rows),
        "{addr}"
    );
    let docs = client
        .get_documents(GetDocumentsRequest {
            doc_ids: ids.clone().collect(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .documents;
    let fixture = chunks();
    assert_eq!(
        docs.iter().map(|d| d.doc_id).collect::<Vec<_>>(),
        ids.clone().collect::<Vec<_>>()
    );
    for doc in &docs {
        let chunk = &fixture[doc.doc_id as usize];
        assert_eq!(doc.text, chunk.text, "doc {}", doc.doc_id);
        let lineage = doc.lineage.as_ref().expect("lineage");
        assert_eq!(
            (
                lineage.parent_id,
                lineage.group_id,
                lineage.span_start,
                lineage.span_end
            ),
            (
                chunk.opinion_id,
                chunk.cluster_id,
                chunk.span_start,
                chunk.span_end
            ),
            "doc {}",
            doc.doc_id
        );
    }
    check_vectors(&mut client, ids).await;
}

/// Every row the flushed shard at `index_path` holds has the span of its
/// whole text as its vector's span.
fn check_spans(index_path: &Path, rows: u64) {
    let set = OpenedSegmentSet::open(segments_root(index_path)).unwrap();
    let mut checked = 0u64;
    for segment in 0..set.len() {
        let reader = set.bm25(segment);
        for row in 0..reader.next_doc_id() {
            let text = Bm25Index::text(reader, row).expect("every row has text");
            assert_eq!(
                reader.vector_span("vector", row),
                Some((0, text.len() as u32)),
                "{} segment {segment} row {row}",
                index_path.display()
            );
            checked += 1;
        }
    }
    assert_eq!(checked, rows, "{}", index_path.display());
}

/// Read each stored vector back one component at a time: an exact rescore
/// with the unit vector on axis `j` scores row `i` at its component `j`.
async fn check_vectors(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    ids: std::ops::Range<u64>,
) {
    for axis in 0..DIM {
        let mut unit = vec![0.0f32; DIM];
        unit[axis] = 1.0;
        let mut hits = client
            .exact_vector_rescore(ExactVectorRescoreRequest {
                field: "vector".into(),
                embedding_model: MODEL.into(),
                vector: unit,
                candidate_ids: ids.clone().collect(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .hits;
        hits.sort_by_key(|hit| hit.doc_id);
        let got: Vec<(u64, f32)> = hits.iter().map(|hit| (hit.doc_id, hit.score)).collect();
        let want: Vec<(u64, f32)> = ids
            .clone()
            .map(|id| (id, vector(id as usize)[axis]))
            .collect();
        assert_eq!(got, want, "axis {axis}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_local_path_persists_the_fixture_rows_with_their_text_and_vectors() {
    let dir = scratch("local");
    write_fixture(&dir);
    write_record(&dir, MODEL);
    let shards = dir.join("shards");
    run_court_ingest(&dir, &local_args(&dir));
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    // Two shards over 320 rows: shard 0 holds ids 0 to 159, shard 1 the rest.
    for (shard, ids) in [(0, 0..160u64), (1, 160..320u64)] {
        let path = shards.join(format!("shard-{shard}.tv"));
        let (addr, task) =
            harness::start_opened_node(shard_config(&analysis, ids.start, path.clone())).await;
        check_shard(&addr, ids.clone()).await;
        task.abort();
        check_spans(&path, ids.end - ids.start);
    }
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

/// Run the remote path into two in-process nodes whose shards hold `ids`
/// each, with `extra` flags, and check both shards. No embedding flag is
/// passed: with `--nodes` the tool reads none, since the nodes state
/// their own embedding.
async fn remote_run(name: &str, ids: [std::ops::Range<u64>; 2], extra: &[String]) {
    let dir = scratch(name);
    write_fixture(&dir);
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let mut nodes = Vec::new();
    for (shard, range) in ids.iter().enumerate() {
        let path = dir.join(format!("shard-{shard}.tv"));
        nodes.push(harness::start_empty_node(shard_config(&analysis, range.start, path)).await);
    }
    let list: Vec<&str> = nodes
        .iter()
        .map(|(addr, _)| addr.trim_start_matches("http://"))
        .collect();
    let mut args = vec![
        format!("--nodes={}", list.join(",")),
        format!("--embedding-model={MODEL}"),
        format!("--analysis-addr={analysis}"),
    ];
    args.extend_from_slice(extra);
    run_court_ingest(&dir, &args);
    for ((addr, _), range) in nodes.iter().zip(ids.clone()) {
        check_shard(addr, range).await;
    }
    for (_, task) in nodes {
        task.abort();
    }
    for (shard, range) in ids.iter().enumerate() {
        check_spans(
            &dir.join(format!("shard-{shard}.tv")),
            range.end - range.start,
        );
    }
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_remote_path_streams_the_fixture_rows_into_running_nodes() {
    remote_run("remote", [0..160, 160..320], &[]).await;
}

/// Unequal shards from explicit split points, and ingest blocks smaller
/// than a shard, so each shard takes several blocks and a short last one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_remote_path_honours_split_points_and_small_blocks() {
    remote_run(
        "remote-split",
        [0..100, 100..320],
        &["--split-points=100".into(), "--ingest-block=48".into()],
    )
    .await;
}

/// Row 50's embedding is missing, so from there on the two files are out
/// of step. The remote path fails at that position, naming both keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_remote_path_fails_when_the_chunk_and_embedding_files_disagree() {
    let dir = scratch("remote-mismatch");
    write_fixture_without(&dir, Some(50));
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let mut nodes = Vec::new();
    for (shard, first) in [0u64, 160].into_iter().enumerate() {
        let path = dir.join(format!("shard-{shard}.tv"));
        nodes.push(harness::start_empty_node(shard_config(&analysis, first, path)).await);
    }
    let list: Vec<&str> = nodes
        .iter()
        .map(|(addr, _)| addr.trim_start_matches("http://"))
        .collect();
    let stderr = court_ingest_failure(
        &dir,
        &[
            format!("--nodes={}", list.join(",")),
            format!("--embedding-model={MODEL}"),
            format!("--analysis-addr={analysis}"),
        ],
    );
    let (opinion, _, ordinal, _) = row(50);
    let (next_opinion, _, next_ordinal, _) = row(51);
    assert!(
        stderr.contains(&format!(
            "chunk/embedding order mismatch at shard 0 position 50: \
             chunk ({opinion}, {ordinal}), embedding ({next_opinion}, {next_ordinal})"
        )),
        "stderr:\n{stderr}"
    );
    for (_, task) in nodes {
        task.abort();
    }
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

/// The local path's arguments for a run into `dir/shards`.
fn local_args(dir: &Path) -> Vec<String> {
    vec![
        "--shards=2".into(),
        format!("--out-dir={}", dir.join("shards").display()),
        format!("--sidecar-bin={}", dir.join("no-such-sidecar").display()),
        "--allow-mock".into(),
        format!("--embedding-model={MODEL}"),
        "--embedding-similarity=dot_product".into(),
        "--embedding-normalize=false".into(),
    ]
}

/// A chunk with no embedding fails the local path, which names it; it
/// does not build a short index.
#[test]
fn the_local_path_fails_on_a_chunk_without_an_embedding() {
    let dir = scratch("local-missing-embedding");
    write_fixture_lacking(&dir, None, Some(50));
    let stderr = court_ingest_failure(&dir, &local_args(&dir));
    let (opinion, _, ordinal, _) = row(50);
    assert!(
        stderr.contains(&format!(
            "1 chunks have no embedding [({opinion}, {ordinal})] and 0 embeddings have no chunk []"
        )),
        "stderr:\n{stderr}"
    );
    assert!(!dir.join("shards").join("shard-0.tv").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// An embedding with no chunk fails the local path too, naming it.
#[test]
fn the_local_path_fails_on_an_embedding_without_a_chunk() {
    let dir = scratch("local-missing-chunk");
    write_fixture_lacking(&dir, Some(200), None);
    let stderr = court_ingest_failure(&dir, &local_args(&dir));
    let (opinion, _, ordinal, _) = row(200);
    assert!(
        stderr.contains(&format!(
            "0 chunks have no embedding [] and 1 embeddings have no chunk [({opinion}, {ordinal})]"
        )),
        "stderr:\n{stderr}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// A key the embeddings file holds twice fails the local path, naming
/// it, instead of keeping the last vector.
#[test]
fn the_local_path_fails_on_a_repeated_embedding_key() {
    let dir = scratch("local-repeated-embedding");
    write_fixture_repeating(&dir, None, Some(120));
    let stderr = court_ingest_failure(&dir, &local_args(&dir));
    let (opinion, _, ordinal, _) = row(120);
    assert!(
        stderr.contains(&format!(
            "the embeddings file holds the key ({opinion}, {ordinal}) more than once"
        )),
        "stderr:\n{stderr}"
    );
    assert!(!dir.join("shards").join("shard-0.tv").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// A key the chunks file holds twice fails the local path, naming it,
/// instead of reporting the second copy as a chunk without an embedding.
#[test]
fn the_local_path_fails_on_a_repeated_chunk_key() {
    let dir = scratch("local-repeated-chunk");
    write_fixture_repeating(&dir, Some(80), None);
    let stderr = court_ingest_failure(&dir, &local_args(&dir));
    let (opinion, _, ordinal, _) = row(80);
    assert!(
        stderr.contains(&format!(
            "the chunks file holds the key ({opinion}, {ordinal}) more than once"
        )),
        "stderr:\n{stderr}"
    );
    assert!(!dir.join("shards").join("shard-0.tv").exists());
    let _ = std::fs::remove_dir_all(dir);
}
