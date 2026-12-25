//! `--skip-list`: the chunks the re-embed left out are left out of the
//! index on both paths, the list must be the one the model record names,
//! and the run ends by checking that the rows and the chunks left out add
//! up to the source.

use pipestream_search::demo::court::{Provenance, SkipList};

use super::*;

/// The fixture rows the skip list names.
const LEFT_OUT: [usize; 2] = [50, 51];
const LIST: &str = "50 garbled text\n51 garbled text\n";

/// The fixture without the embeddings of the listed rows, the skip list,
/// and a record that names the list (or `recorded` instead of it).
pub(super) fn write_skipping(dir: &Path, recorded: Option<&str>) {
    write_fixture(dir);
    let file = std::fs::File::create(dir.join("embeddings.bin")).unwrap();
    let mut writer = EmbeddingWriter::create(file, DIM as u32).unwrap();
    for i in kept() {
        let (opinion, _, ordinal, _) = row(i);
        writer.write(opinion, ordinal, &vector(i)).unwrap();
    }
    writer.finish().unwrap();
    std::fs::write(dir.join("skip.txt"), LIST).unwrap();
    let named = SkipList::parse(recorded.unwrap_or(LIST)).unwrap();
    Provenance {
        model: MODEL.to_string(),
        dims: DIM as u32,
        records: kept().len() as u64,
        safetensors_sha256: "0".repeat(64),
        tokenizer_sha256: "0".repeat(64),
        skipped: Some(named.skipped()),
    }
    .write(&dir.join("embeddings.bin"))
    .unwrap();
}

/// The fixture rows the index holds, in order.
pub(super) fn kept() -> Vec<usize> {
    (0..ROWS).filter(|i| !LEFT_OUT.contains(i)).collect()
}

pub(super) fn skip_arg(dir: &Path) -> String {
    format!("--skip-list={}", dir.join("skip.txt").display())
}

/// The shard at `addr` holds the kept rows `rows` at ids `first..`: each
/// document is its chunk's text, and each vector its chunk's.
pub(super) async fn check_kept(addr: &str, first: u64, rows: &[usize]) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    let n = rows.len() as u64;
    assert_eq!((health.bm25_docs, health.num_vectors), (n, n), "{addr}");
    let ids: Vec<u64> = (first..first + n).collect();
    let docs = client
        .get_documents(GetDocumentsRequest {
            doc_ids: ids.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .documents;
    let fixture = chunks();
    let texts: Vec<&str> = docs.iter().map(|d| d.text.as_str()).collect();
    let want: Vec<&str> = rows.iter().map(|&i| fixture[i].text.as_str()).collect();
    assert_eq!(texts, want, "{addr}");
    let mut unit = vec![0.0f32; DIM];
    unit[0] = 1.0;
    let mut hits = client
        .exact_vector_rescore(ExactVectorRescoreRequest {
            field: "vector".into(),
            embedding_model: MODEL.into(),
            vector: unit,
            candidate_ids: ids,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .hits;
    hits.sort_by_key(|hit| hit.doc_id);
    let got: Vec<f32> = hits.iter().map(|hit| hit.score).collect();
    let want: Vec<f32> = rows.iter().map(|&i| vector(i)[0]).collect();
    assert_eq!(got, want, "{addr}");
}

fn assert_totals(out: &std::process::Output) {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    for part in [
        "left out: chunk 50: garbled text",
        "left out: chunk 51: garbled text",
        "318 rows indexed + 2 left out = 320 chunks in the source",
    ] {
        assert!(stderr.contains(part), "{part} missing from {stderr}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_local_path_leaves_out_the_listed_chunks() {
    let dir = scratch("local-skip");
    write_skipping(&dir, None);
    let mut args = local_args(&dir);
    args.push(skip_arg(&dir));
    assert_totals(&court_ingest_output(&dir, &args));
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let kept = kept();
    for (shard, rows) in [(0, &kept[..159]), (1, &kept[159..])] {
        let first = if shard == 0 { 0 } else { 159 };
        let path = dir.join("shards").join(format!("shard-{shard}.tv"));
        let (addr, task) =
            harness::start_opened_node(shard_config(&analysis, first, path.clone())).await;
        check_kept(&addr, first, rows).await;
        task.abort();
        check_spans(&path, rows.len() as u64);
    }
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_remote_path_leaves_out_the_listed_chunks() {
    let dir = scratch("remote-skip");
    write_skipping(&dir, None);
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let mut nodes = Vec::new();
    for (shard, first) in [0u64, 159].into_iter().enumerate() {
        let path = dir.join(format!("shard-{shard}.tv"));
        nodes.push(harness::start_empty_node(shard_config(&analysis, first, path)).await);
    }
    let list: Vec<&str> = nodes
        .iter()
        .map(|(addr, _)| addr.trim_start_matches("http://"))
        .collect();
    let args = [
        format!("--nodes={}", list.join(",")),
        format!("--analysis-addr={analysis}"),
        "--ingest-block=48".into(),
        skip_arg(&dir),
    ];
    assert_totals(&court_ingest_output(&dir, &args));
    let kept = kept();
    check_kept(&nodes[0].0, 0, &kept[..159]).await;
    check_kept(&nodes[1].0, 159, &kept[159..]).await;
    for (_, task) in nodes {
        task.abort();
    }
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

/// A run without the list the record names, or with another list, is
/// refused before any shard is built.
#[test]
fn the_skip_list_must_be_the_one_the_record_names() {
    let dir = scratch("skip-mismatch");
    write_skipping(&dir, None);
    let stderr = court_ingest_failure(&dir, &local_args(&dir));
    assert!(stderr.contains("pass that list as --skip-list"), "{stderr}");
    write_skipping(&dir, Some("50 garbled text\n"));
    let mut args = local_args(&dir);
    args.push(skip_arg(&dir));
    let stderr = court_ingest_failure(&dir, &args);
    assert!(stderr.contains("but the list given names 2"), "{stderr}");
    assert!(!dir.join("shards").join("shard-0.tv").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// A listed chunk the chunks file does not hold stops the run.
#[test]
fn a_listed_chunk_the_source_lacks_stops_the_run() {
    let dir = scratch("skip-absent");
    write_skipping(
        &dir,
        Some("50 garbled text\n51 garbled text\n999 elsewhere\n"),
    );
    std::fs::write(
        dir.join("skip.txt"),
        "50 garbled text\n51 garbled text\n999 elsewhere\n",
    )
    .unwrap();
    let mut args = local_args(&dir);
    args.push(skip_arg(&dir));
    let stderr = court_ingest_failure(&dir, &args);
    assert!(
        stderr.contains("1 chunk(s) on the skip list are not in the source, first chunk 999"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(dir);
}
