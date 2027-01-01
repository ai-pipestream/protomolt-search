//! Vector source spans and routing keys through a compaction from segments: the seeded rows
//! carry a span over their group word, and every output row still names
//! that word of its own text.

use super::*;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::pb::OffsetSpan;

/// Row `i`'s span: its group word.
fn span_of(i: usize) -> OffsetSpan {
    let start = format!("row{i} common ").len() as u32;
    OffsetSpan {
        start,
        end: start + GROUPS[i % 3].len() as u32,
    }
}

/// `request` with the routing key of each row in `rows`.
pub(crate) fn keyed<T>(request: T, rows: std::ops::Range<usize>) -> Request<T> {
    use pipestream_search::replication::{encode_stable_keys, STABLE_KEYS_METADATA};
    let keys: Vec<Vec<u8>> = rows.map(|i| format!("case-{i}").into_bytes()).collect();
    let keys = encode_stable_keys(&keys).unwrap();
    let mut request = Request::new(request);
    let keys = tonic::metadata::MetadataValue::from_bytes(&keys);
    (request.metadata_mut()).insert_bin(STABLE_KEYS_METADATA, keys);
    request
}

/// One `AddVectors` batch for rows `rows`: their vectors, each with its
/// span.
pub(crate) fn vector_batch(rows: std::ops::Range<usize>) -> AddVectorsRequest {
    let mut vectors = Vec::with_capacity(rows.len() * DIM);
    for i in rows.clone() {
        vectors.extend_from_slice(&row(i).vector);
    }
    AddVectorsRequest {
        source_spans: rows.map(span_of).collect(),
        embedding_model: TEST_MODEL.into(),
        ..AddVectorsRequest::vectors_only(vectors, DIM as u32, TEST_MODEL)
    }
}

/// Every stored row of the catalog has its own row's span. Returns the
/// rows checked.
fn check_spans(index_path: &Path) -> usize {
    let set =
        pipestream_search::segments::OpenedSegmentSet::open(segments_root(index_path)).unwrap();
    let mut checked = 0;
    for s in 0..set.len() {
        let reader = set.bm25(s);
        for slot in 0..reader.next_doc_id() {
            let Some(text) = Bm25Index::text(reader, slot) else {
                continue;
            };
            let i = number_of(&text);
            let expected = span_of(i);
            assert_eq!(
                reader.vector_span("semantic", slot),
                Some((expected.start, expected.end)),
                "segment {s} slot {slot} ({text:?})"
            );
            let key = format!("case-{i}");
            assert_eq!(reader.routing_key(slot), Some(key.as_bytes()));
            assert_eq!(
                &text[expected.start as usize..expected.end as usize],
                GROUPS[i % 3]
            );
            checked += 1;
        }
    }
    checked
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_survive_a_compaction_from_segments() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = tempdir("from-segments-spans");
    let rows = 4 * SEAL + 7;
    let (index_path, addr, handle) = serve_fixture(&dir, "spans.vector", &analysis, rows).await;
    assert_eq!(check_spans(&index_path), rows);
    let compacted = compact(&addr, partition_request()).await.unwrap();
    assert_eq!(compacted.rows_after as usize, rows);
    assert_eq!(check_spans(&index_path), rows);
    handle.abort();
    std::fs::remove_dir_all(&*dir).ok();
}
