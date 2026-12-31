//! `--resume` after a driver died between a block's documents and its
//! vectors: the vectors that are missing are sent with their spans, and only
//! when the embeddings file has them in the order of the chunks file.

use super::*;
use pipestream_search::pb::{AddDocumentsRequest, AddVectorsRequest, DocLineage, OffsetSpan};

/// The documents of the fixture rows `rows` and the vectors of the first
/// `vectors` of them, as a driver that died left them. The resumed run keeps
/// the rows `kept`.
pub(super) async fn left_behind(addr: &str, kept: &[usize], rows: &[usize], vectors: usize) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    // The rows the tool samples: a resumed run must fit the same backend.
    let sample: Vec<f32> = kept.iter().step_by(300).flat_map(|&i| vector(i)).collect();
    let (shift, scale) = harness::fit_calibration(DIM, 4, &sample);
    client
        .configure_vector_backend(harness::embedded_backend_request(DIM, 4, &shift, &scale))
        .await
        .unwrap();
    let fixture = chunks();
    let held: Vec<&Chunk> = rows.iter().map(|&i| &fixture[i]).collect();
    let documents: Vec<AddDocumentsRequest> = held
        .iter()
        .map(|chunk| AddDocumentsRequest {
            text: chunk.text.clone(),
            analysis: Some(pipestream_search::analyzer::body_spec()),
            lineage: Some(DocLineage {
                parent_id: chunk.opinion_id,
                group_id: chunk.cluster_id,
                span_start: chunk.span_start,
                span_end: chunk.span_end,
            }),
            ..Default::default()
        })
        .collect();
    client
        .add_documents(tokio_stream::iter(documents))
        .await
        .unwrap();
    if vectors == 0 {
        return;
    }
    let batch = AddVectorsRequest {
        vectors: rows[..vectors].iter().flat_map(|&i| vector(i)).collect(),
        dim: DIM as u32,
        materialized_rows: Vec::new(),
        source_spans: held[..vectors]
            .iter()
            .map(|chunk| OffsetSpan {
                start: 0,
                end: chunk.text.len() as u32,
            })
            .collect(),
        embedding_model: super::MODEL.into(),
        first_row: None,
    };
    pipestream_search::harness::add_vectors(&client, tokio_stream::iter([batch]))
        .await
        .unwrap();
}

/// A resume over a shard with `docs` documents and `vectors` vectors ends
/// with every row's text, vector and span.
async fn resumed(name: &str, docs: usize, vectors: usize) {
    let dir = scratch(name);
    write_fixture(&dir);
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let path = dir.join("shard-0.tv");
    let (addr, task) = harness::start_empty_node(shard_config(&analysis, 0, path.clone())).await;
    let rows: Vec<usize> = (0..ROWS).collect();
    left_behind(&addr, &rows, &rows[..docs], vectors).await;
    let node = addr.trim_start_matches("http://");
    run_court_ingest(
        &dir,
        &[
            format!("--nodes={node}"),
            format!("--embedding-model={}", super::MODEL),
            format!("--analysis-addr={analysis}"),
            "--resume".into(),
            "--ingest-block=48".into(),
        ],
    );
    check_shard(&addr, 0..ROWS as u64).await;
    task.abort();
    check_spans(&path, ROWS as u64);
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_sends_the_missing_vectors_of_the_last_block_with_their_spans() {
    resumed("resume-none", 48, 0).await;
    resumed("resume-part", 90, 61).await;
    resumed("resume-last", ROWS, 300).await;
}

/// Rows 70 and 71 have changed places in the embeddings file, and their
/// documents are in the shard already. The resume refuses instead of giving
/// each document the other's vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_refuses_a_vector_of_another_chunk() {
    let dir = scratch("resume-mismatch");
    write_fixture(&dir);
    let file = std::fs::File::create(dir.join("embeddings.bin")).unwrap();
    let mut writer = EmbeddingWriter::create(file, DIM as u32).unwrap();
    for i in 0..ROWS {
        let i = match i {
            70 => 71,
            71 => 70,
            _ => i,
        };
        let (opinion, _, ordinal, _) = row(i);
        writer.write(opinion, ordinal, &vector(i)).unwrap();
    }
    writer.finish().unwrap();
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let path = dir.join("shard-0.tv");
    let (addr, task) = harness::start_empty_node(shard_config(&analysis, 0, path)).await;
    let rows: Vec<usize> = (0..ROWS).collect();
    left_behind(&addr, &rows, &rows[..90], 61).await;
    let node = addr.trim_start_matches("http://");
    let stderr = court_ingest_failure(
        &dir,
        &[
            format!("--nodes={node}"),
            format!("--embedding-model={}", super::MODEL),
            format!("--analysis-addr={analysis}"),
            "--resume".into(),
        ],
    );
    assert!(
        stderr.contains("chunk/embedding order mismatch at shard 0 position 70"),
        "stderr:\n{stderr}"
    );
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!((health.bm25_docs, health.num_vectors), (90, 61));
    task.abort();
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
