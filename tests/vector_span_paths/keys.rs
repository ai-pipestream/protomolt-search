//! The routing key of each row through the paths that write segments. Every sealed row
//! has the key that it was sent with, read from the segment alone; a row that has a
//! vector and no document has it at its own place too. Rows are told apart by their
//! vectors, whatever number a path gives them.

use super::moves::{ingest_keyed, keyed_as};
use super::*;
use pipestream_search::placement::{PlacementNodeConfig, PlacementTreeConfig};

/// The rows that have a vector and no document, first in each shard here.
const VECTORS_ALONE: usize = 40;

/// Row `i`'s key. Every seventh row has none.
fn key(i: usize) -> Vec<u8> {
    match i % 7 {
        3 => Vec::new(),
        _ => format!("case-{i}").into_bytes(),
    }
}

fn keys(rows: std::ops::Range<usize>) -> Vec<Vec<u8>> {
    rows.map(key).collect()
}

/// One vector per request, as a keyed stream carries them, without a span.
fn vectors_alone(fixture: &Fixture, rows: std::ops::Range<usize>) -> Vec<AddVectorsRequest> {
    rows.map(|i| AddVectorsRequest::vectors_only(fixture.vectors(i..i + 1), DIM as u32, TEST_MODEL))
        .collect()
}

async fn send_vectors(
    fixture: &Fixture,
    client: &mut NodeServiceClient<Channel>,
    rows: std::ops::Range<usize>,
) {
    let stream = tokio_stream::iter(vectors_alone(fixture, rows.clone()));
    let request = keyed_as(stream, &keys(rows));
    pipestream_search::harness::add_vectors(client, request)
        .await
        .unwrap();
}

/// Rows without a document, sealed, then rows with both, sealed.
async fn ingest_mixed(fixture: &Fixture, client: &mut NodeServiceClient<Channel>) {
    send_vectors(fixture, client, 0..VECTORS_ALONE).await;
    flush(client).await;
    ingest_keyed(fixture, client, VECTORS_ALONE..ROWS, key).await;
    flush(client).await;
}

/// Check the key of every sealed row under `root`; the rows of `fixture` found there.
fn check_keys(fixture: &Fixture, root: &Path) -> Vec<usize> {
    check_keys_of(fixture, root, key)
}

fn check_keys_of(fixture: &Fixture, root: &Path, key: fn(usize) -> Vec<u8>) -> Vec<usize> {
    let set = OpenedSegmentSet::open(root).unwrap();
    let mut found = Vec::new();
    for segment in 0..set.len() {
        let exact = set.exact_vectors(segment).expect("every row has a vector");
        let reader = set.bm25(segment);
        for row in 0..exact.len() {
            let vector = exact.row_values(row, row + 1).unwrap();
            let source = (0..ROWS)
                .find(|&i| fixture.vectors(i..i + 1) == vector)
                .expect("a row of the corpus");
            let held = reader.routing_key(row as u32).unwrap_or_default();
            assert_eq!(held, key(source), "segment {segment} row {row}");
            found.push(source);
        }
    }
    found.sort_unstable();
    found
}

fn all(rows: std::ops::Range<usize>) -> Vec<usize> {
    rows.collect()
}

fn generation(fixture: &Fixture) -> PathBuf {
    reshard::resolve_gen(&pipestream_search::wal::wal_dir(&fixture.index_path)).unwrap()
}

/// The keys of all children together, which have each row once.
fn check_children(fixture: &Fixture, children: &[reshard::ChildImage]) {
    let mut found: Vec<usize> = children
        .iter()
        .flat_map(|child| check_keys(fixture, &segments_root(&child.vector_path)))
        .collect();
    found.sort_unstable();
    assert_eq!(found, all(0..ROWS));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sealed_rows_have_their_keys_also_after_a_restart_and_a_compaction() {
    let fixture = Fixture::new("key-seal").await;
    let (server, mut client) = fixture.start().await;
    let root = segments_root(&fixture.index_path);
    ingest_mixed(&fixture, &mut client).await;
    assert_eq!(check_keys(&fixture, &root), all(0..ROWS));
    drop(client);
    server.abort();
    let _ = server.await;
    let (addr, server) =
        common::start_opened_node(config(&fixture.index_path, &fixture.analysis)).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let compacted = client.compact_shard(CompactShardRequest::default()).await;
    assert_eq!(compacted.unwrap().into_inner().rows_after as usize, ROWS);
    assert_eq!(check_keys(&fixture, &root), all(0..ROWS));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partitioned_compaction_keeps_the_keys() {
    let fixture = Fixture::new("key-partition").await;
    let (_server, mut client) = fixture.start().await;
    ingest_keyed(&fixture, &mut client, 0..ROWS, key).await;
    flush(&mut client).await;
    let request = CompactShardRequest {
        partition_column: "num".into(),
        tail_bound: 32,
        ..Default::default()
    };
    let compacted = client.compact_shard(request).await.unwrap().into_inner();
    assert_eq!(compacted.rows_after as usize, ROWS);
    assert_eq!(
        check_keys(&fixture, &segments_root(&fixture.index_path)),
        all(0..ROWS)
    );
}

/// With documents behind the rows without one, and with no document at all: a child
/// has a file for its keys either way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_children_of_a_split_have_the_keys() {
    for documents in [true, false] {
        let fixture = Fixture::new("key-split").await;
        let (_server, mut client) = fixture.start().await;
        match documents {
            true => ingest_mixed(&fixture, &mut client).await,
            false => send_vectors(&fixture, &mut client, 0..ROWS).await,
        }
        flush(&mut client).await;
        let generation = generation(&fixture);
        let out = fixture.dir.join("split");
        let request = reshard::SplitRequest::new(std::slice::from_ref(&generation), 2, &out)
            .slot_stride(25_000_000);
        let mut analyzer = replay_analyzer(&fixture.analysis);
        let output = reshard::split_logs_with(&request, &mut analyzer).unwrap();
        check_children(&fixture, &output.children);
    }
}

/// A split by a rule, whose second leaf has two shards that share the rows by their
/// keys: from the segments each child gets the rows that it gets from the logs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_children_of_a_placement_split_have_the_keys() {
    let fixture = Fixture::new("key-tree").await;
    let (_server, mut client) = fixture.start().await;
    let key = |i: usize| format!("case-{i}").into_bytes();
    ingest_keyed(&fixture, &mut client, 0..ROWS, key).await;
    flush(&mut client).await;
    let node = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.into(),
        cel: cel.map(str::to_string),
        ..Default::default()
    };
    let high = PlacementNodeConfig {
        shards: 2,
        ..node("high", None)
    };
    let tree = PlacementTreeConfig {
        column: "placement".into(),
        level_bits: 9,
        nodes: vec![node("low", Some("num < 60")), high],
    };
    let mut placed = Vec::new();
    for (source, name) in [
        (reshard::TreeRowSource::Logs, "logs"),
        (reshard::TreeRowSource::Segments, "segments"),
    ] {
        let options = reshard::TreeSplitOptions {
            source,
            ..Default::default()
        };
        let out = reshard::split_placement_tree_logs(
            &[generation(&fixture)],
            &tree,
            &fixture.dir.join(name),
            &[0, 25_000_000, 50_000_000],
            None,
            options,
            &mut replay_analyzer(&fixture.analysis),
        )
        .unwrap();
        let children = out.images.children.iter();
        let rows: Vec<Vec<usize>> = children
            .map(|child| check_keys_of(&fixture, &segments_root(&child.vector_path), key))
            .collect();
        assert_eq!(rows[0], all(0..60));
        assert!(!rows[1].is_empty() && !rows[2].is_empty(), "{rows:?}");
        assert_eq!(rows[1].len() + rows[2].len(), ROWS - 60);
        placed.push(rows);
    }
    assert_eq!(placed[0], placed[1]);
}

/// A split of the log refuses a row with two keys, so such a vector isn't stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_with_another_key_than_its_document_is_refused() {
    let fixture = Fixture::new("key-other").await;
    let (_server, mut client) = fixture.start().await;
    let documents = |i: usize| AddDocumentsRequest {
        text: text(i),
        ..Default::default()
    };
    let stream = tokio_stream::iter([documents(0), documents(1)]);
    client
        .add_documents(keyed_as(stream, &keys(0..2)))
        .await
        .unwrap();
    let vector = |i: usize, key: &[u8]| {
        let stream = tokio_stream::iter(vectors_alone(&fixture, i..i + 1));
        keyed_as(stream, &[key.to_vec()])
    };
    let refused = pipestream_search::harness::add_vectors(&client, vector(0, b"case-9"));
    let refused = refused.await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
    for part in ["case-0", "case-9"] {
        assert!(refused.message().contains(part), "{refused}");
    }
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!(health.num_vectors, 0);
    // The same key, and none: the row keeps its document's.
    for (row, key) in [(0, b"case-0".as_slice()), (1, b"")] {
        pipestream_search::harness::add_vectors(&client, vector(row, key))
            .await
            .unwrap();
    }
    flush(&mut client).await;
    assert_eq!(
        check_keys(&fixture, &segments_root(&fixture.index_path)),
        all(0..2)
    );
}
