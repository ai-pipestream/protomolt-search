//! `--resume` with a skip list: the rows a shard holds must be the chunks
//! this run's list leaves in, in every place the two lists could differ.

use super::resume::left_behind;
use super::skip::{check_kept, kept, skip_arg, write_skipping};
use super::*;

/// What a run in `mode` with the fixture's list makes of one shard that holds the
/// first `docs` documents and `vectors` vectors of the chunks that `begun`
/// does not name. The shard's row counts come after the run.
async fn resume_over(
    name: &str,
    mode: &str,
    begun: &[usize],
    docs: usize,
    vectors: usize,
) -> (std::process::Output, (u64, u64)) {
    let dir = scratch(name);
    write_skipping(&dir, None);
    let (analysis, analysis_task) = mock_analysis::start_mock_analysis().await;
    let path = dir.join("shard-0.tv");
    let (addr, task) = harness::start_empty_node(shard_config(&analysis, 0, path.clone())).await;
    let held: Vec<usize> = (0..ROWS).filter(|i| !begun.contains(i)).collect();
    left_behind(&addr, &kept(), &held[..docs], vectors).await;
    let out = court_ingest_output(
        &dir,
        &[
            format!("--nodes={}", addr.trim_start_matches("http://")),
            format!("--analysis-addr={analysis}"),
            mode.into(),
            "--ingest-block=48".into(),
            skip_arg(&dir),
        ],
    );
    if out.status.success() {
        check_kept(&addr, 0, &kept()).await;
    }
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    task.abort();
    if out.status.success() && mode == "--resume" {
        // Vectors sent alone carry no spans.
        check_spans(&path, kept().len() as u64);
    }
    analysis_task.abort();
    let _ = std::fs::remove_dir_all(dir);
    (out, (health.bm25_docs, health.num_vectors))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_under_the_same_list_ends_with_the_kept_rows() {
    // Stopped before, at and after the chunks left out, and at the end.
    for (docs, vectors) in [(48, 20), (50, 50), (51, 50), (90, 61), (318, 300)] {
        let name = format!("resume-skip-{docs}");
        let (out, _) = resume_over(&name, "--resume", &[50, 51], docs, vectors).await;
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{docs} documents: {stderr}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_refuses_a_shard_begun_under_another_list() {
    // The run leaves out chunks 50 and 51. Each shard holds 90 rows; the row
    // named is the first one compared that holds another chunk.
    let cases: [(&[usize], usize); 5] = [
        (&[], 50),
        (&[0], 0),
        (&[50, 60], 50),
        (&[40, 50], 49),
        (&[50, 51, 80], 89),
    ];
    for (n, (begun, row)) in cases.into_iter().enumerate() {
        let (out, held) =
            resume_over(&format!("resume-other-{n}"), "--resume", begun, 90, 90).await;
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "begun without {begun:?}: {stderr}");
        let says = format!("shard 0: row {row} does not hold chunk");
        assert!(stderr.contains(&says), "begun without {begun:?}: {stderr}");
        assert_eq!(held, (90, 90), "nothing is added");
    }
}

/// Vectors alone, sent to a shard whose documents another list chose, would
/// give a document its neighbour's vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vectors_alone_are_refused_for_documents_of_another_list() {
    let (out, _) = resume_over("vectors-same", "--vectors-only", &[50, 51], 318, 0).await;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    let (out, held) = resume_over("vectors-other", "--vectors-only", &[5, 6], 318, 0).await;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains("does not hold chunk"), "{stderr}");
    assert_eq!(held, (318, 0), "nothing is added");
}
