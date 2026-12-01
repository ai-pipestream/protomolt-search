//! The online run: rows land through the public RPCs while a from-segments
//! compaction builds. A row here is two calls (`AddDocuments`, then
//! `AddVectors`), and the compaction's own seals (the cutoff, each catch-up
//! pass, the cutover) refuse a tail caught between them, so the runs below
//! follow that answer instead of racing it.

use super::*;
use pipestream_search::compaction::default_work_dir;
use std::collections::BTreeSet;

/// The seeded corpus.
const N: usize = 3_000;
/// Rows written beside each compaction: past two seal bounds, so the tail
/// seals itself during the build and leaves a remainder for the catch-up.
const BATCH: usize = 2 * SEAL + 4;
/// Compactions tried before the run gives up; counted, never timed.
const ATTEMPTS: usize = 8;

type Run = tokio::task::JoinHandle<Result<CompactShardResponse, tonic::Status>>;

async fn add_document(node: &mut NodeServiceClient<Channel>, i: usize) {
    node.add_documents(Request::new(tokio_stream::iter([doc_of(i)])))
        .await
        .unwrap();
}

async fn add_vector(node: &mut NodeServiceClient<Channel>, i: usize) {
    let vectors = AddVectorsRequest {
        materialized_rows: Vec::new(),
        vectors: row(i).vector,
        dim: DIM as u32,
    };
    node.add_vectors(Request::new(tokio_stream::iter([vectors])))
        .await
        .unwrap();
}

fn start_compaction(addr: &str) -> Run {
    let addr = addr.to_string();
    tokio::spawn(async move { compact(&addr, partition_request()).await })
}

/// Wait until the run has pinned its cutoff: the build directory appears
/// only after the cutoff seal. A run that ends first ends the wait, and
/// the answer is whether the directory was seen.
async fn cutoff_pinned(index_path: &Path, run: &Run) -> bool {
    let build = default_work_dir(index_path).join("build");
    loop {
        if build.exists() {
            return true;
        }
        if run.is_finished() {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// The `(documents, vectors)` a count refusal names: "the tail has D
/// documents and V vectors; ...".
fn named_counts(message: &str) -> Option<(u64, u64)> {
    let rest = message.strip_prefix("the tail has ")?;
    let (documents, rest) = rest.split_once(" documents and ")?;
    let (vectors, _) = rest.split_once(" vectors")?;
    Some((documents.parse().ok()?, vectors.parse().ok()?))
}

/// The by-name answer of a seal that met exactly one row whose vector
/// has not landed. Any other refusal is not this one.
fn is_half_written_row(status: &tonic::Status) -> bool {
    let message = status.message();
    let one_behind = named_counts(message).is_some_and(|(d, v)| d == v + 1);
    let awaited = message.contains("documents whose vectors have not arrived");
    status.code() == tonic::Code::FailedPrecondition && (one_behind || awaited)
}

/// What the refusals ask for before a retry: the work directory and the
/// staged outputs a refused run left unpublished are removed.
fn clear_refused_run(index_path: &Path) {
    let _ = std::fs::remove_dir_all(default_work_dir(index_path));
    let published: BTreeSet<String> = read_manifest(index_path)
        .segments
        .into_iter()
        .map(|segment| segment.segment_id)
        .collect();
    for entry in std::fs::read_dir(segments_root(index_path).join("segments")).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("cmp-") && !published.contains(&name) {
            std::fs::remove_dir_all(entry.path()).unwrap();
        }
    }
}

/// Compact while a batch of rows lands beside the build, until a run
/// completes. Each batch starts once its run has pinned the cutoff, so its
/// rows are later writes; a run whose seal meets one of them half written
/// refuses by name and the next run takes a fresh batch. Returns the
/// response and the rows appended in all.
async fn compact_beside_writes(addr: &str, index_path: &Path) -> (CompactShardResponse, usize) {
    let mut node = client(addr).await;
    for attempt in 0..ATTEMPTS {
        let run = start_compaction(addr);
        let pinned = cutoff_pinned(index_path, &run).await;
        assert!(pinned, "run {attempt} ended before its cutoff was seen");
        let first = N + attempt * BATCH;
        for i in first..first + BATCH {
            add_document(&mut node, i).await;
            add_vector(&mut node, i).await;
        }
        match run.await.unwrap() {
            Ok(response) => return (response, first + BATCH - N),
            Err(status) if is_half_written_row(&status) => clear_refused_run(index_path),
            Err(status) => panic!("compaction beside live writes: {status}"),
        }
    }
    panic!("{ATTEMPTS} compactions in a row met a half-written row at a seal")
}

/// The response's accounting: the cutoff set is the seeded rows plus the
/// batches of refused runs, and each row of the last batch is carried by
/// the cutover or lands behind it, once.
async fn check_accounting(addr: &str, response: &CompactShardResponse, appends: usize) {
    let doomed = N.div_ceil(7) as u64;
    let earlier = (appends - BATCH) as u64;
    assert_eq!(response.layout, "segments");
    assert_eq!(response.partition_column, "num");
    assert_eq!(response.wal_generation, 0, "no log is rewritten");
    assert_eq!(response.rows_before, N as u64 + earlier, "the cutoff set");
    assert_eq!(response.tombstones_reclaimed, doomed);
    assert!(
        response.tail_records_applied > 0,
        "rows written beside the build were caught up after the cutoff"
    );
    assert_eq!(
        response.rows_after,
        N as u64 - doomed + earlier + response.tail_records_applied,
    );
    let health = client(addr)
        .await
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner();
    let behind = health
        .document_slots
        .checked_sub(response.rows_after)
        .expect("the shard holds every row the cutover reported");
    assert_eq!(
        response.tail_records_applied + behind,
        BATCH as u64,
        "each row of the last batch is carried or lands behind the cutover, once"
    );
}

/// The layout: partition ranges, then the carried tail segments.
fn check_carried_layout(index_path: &Path) {
    let manifest = read_manifest(index_path);
    check_partitions(&manifest, "cmp-");
    let carried: Vec<_> = manifest
        .segments
        .iter()
        .filter(|s| !s.segment_id.starts_with("cmp-"))
        .collect();
    assert!(
        !carried.is_empty(),
        "the appended rows sealed unordered behind the partitions"
    );
    for segment in &carried {
        assert!(segment.summary.as_ref().unwrap().partition.is_none());
    }
}

async fn sorted_texts(addr: &str) -> Vec<String> {
    let mut texts = all_texts(addr).await;
    texts.sort();
    texts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn walless_catalog_compacts_into_partitions_while_writes_continue() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("online");
    let (index_path, addr, handle) = serve_fixture(&dir, "shard.tv", &analysis, N).await;

    // Tombstones before the cutoff: every seventh row is gone and must
    // never reappear.
    let doomed: Vec<u64> = (0..N).step_by(7).map(|i| i as u64).collect();
    let deleted = client(&addr)
        .await
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: doomed.clone(),
            expected_wal_generation: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.deleted as usize, doomed.len());

    let (response, appends) = compact_beside_writes(&addr, &index_path).await;
    eprintln!("walless compaction: {response:?}");
    check_accounting(&addr, &response, appends).await;
    check_carried_layout(&index_path);

    // Exactly once: the live texts are the seeded live rows plus every
    // appended row, no duplicates, no losses, no resurrected tombstones.
    client(&addr).await.flush(FlushRequest {}).await.unwrap();
    let mut expected: Vec<usize> = (0..N).filter(|i| i % 7 != 0).collect();
    expected.extend(N..N + appends);
    let mut expected_texts: Vec<String> = expected.iter().map(|&i| row(i).text).collect();
    expected_texts.sort();
    assert_eq!(sorted_texts(&addr).await, expected_texts);

    // Every read path equals a shard built fresh from the final set.
    let (reference, reference_handle) =
        reference_shard(&dir, "reference.tv", &analysis, &expected).await;
    let reference_reads = observe(&reference, &analysis).await;
    assert_eq!(observe(&addr, &analysis).await, reference_reads);

    // The stored sources, identities, lineage and declared tables.
    check_sources_and_tables(&index_path);

    // A reopen from disk serves the same.
    handle.abort();
    let _ = handle.await;
    let (reopened, reopened_handle) =
        start_opened_node(config(index_path.clone(), &analysis)).await;
    assert_eq!(observe(&reopened, &analysis).await, reference_reads);

    // The next partitioned compaction folds the carried tail segments
    // in: one layout, keyed ranges only.
    let second = compact(&reopened, partition_request()).await.unwrap();
    assert_eq!(second.partition_column, "num");
    let manifest = read_manifest(&index_path);
    check_partitions(&manifest, "cmp-");
    assert!(
        manifest
            .segments
            .iter()
            .all(|s| s.segment_id.starts_with("cmp-")),
        "every segment is a partition after the second compaction"
    );
    assert_eq!(sorted_texts(&reopened).await, expected_texts);
    assert_eq!(observe(&reopened, &analysis).await, reference_reads);
    reference_handle.abort();
    reopened_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A row caught between its two calls when the request arrives: the
/// preflight refuses naming the counts and starts nothing, and the same
/// request runs once the vector has landed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_half_written_row_refuses_the_walless_cut_until_its_vector_lands() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("half-row");
    let rows = 4 * SEAL;
    let (index_path, addr, handle) = serve_fixture(&dir, "shard.tv", &analysis, rows).await;
    let manifest = read_manifest(&index_path);
    let mut node = client(&addr).await;
    add_document(&mut node, rows).await;

    let status = compact(&addr, partition_request()).await.unwrap_err();
    assert!(is_half_written_row(&status), "{status}");
    assert!(
        status
            .message()
            .contains("the tail has 1 documents and 0 vectors; compaction cuts at a row boundary"),
        "{status}"
    );
    assert!(!default_work_dir(&index_path).exists());
    assert_eq!(read_manifest(&index_path), manifest);

    add_vector(&mut node, rows).await;
    let done = compact(&addr, partition_request()).await.unwrap();
    assert_eq!(
        (done.rows_before, done.rows_after),
        (rows as u64 + 1, rows as u64 + 1)
    );
    let expected: Vec<String> = {
        let mut texts: Vec<String> = (0..=rows).map(|i| row(i).text).collect();
        texts.sort();
        texts
    };
    assert_eq!(sorted_texts(&addr).await, expected);
    handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
