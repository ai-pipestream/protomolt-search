//! Spans through the paths that resend or rebuild rows: the live reshard
//! tail, a placement split built from the logs, and a crash between a
//! seal and a flush.

use super::*;
use pipestream_search::harness::TEST_MODEL;

/// Row `i`'s key in the live reshard tail, which routes by it.
fn key(i: usize) -> Vec<u8> {
    format!("row-{i}").into_bytes()
}

/// `request` carrying one stable routing key per row; an empty one stands for none.
pub(super) fn keyed_as<T>(request: T, keys: &[Vec<u8>]) -> tonic::Request<T> {
    let encoded = pipestream_search::replication::encode_stable_keys(keys).unwrap();
    let mut request = tonic::Request::new(request);
    request.metadata_mut().insert_bin(
        pipestream_search::replication::STABLE_KEYS_METADATA,
        tonic::metadata::MetadataValue::from_bytes(&encoded),
    );
    request
}

/// Documents, then vectors with their spans, for `rows`, each with its `key`.
pub(super) async fn ingest_keyed(
    fixture: &Fixture,
    client: &mut NodeServiceClient<Channel>,
    rows: std::ops::Range<usize>,
    key: fn(usize) -> Vec<u8>,
) {
    let keys: Vec<Vec<u8>> = rows.clone().map(key).collect();
    let docs: Vec<AddDocumentsRequest> = rows
        .clone()
        .map(|i| AddDocumentsRequest {
            text: text(i),
            integers: vec![IntegerValue {
                field: "num".into(),
                value: i as i64,
            }],
            lineage: Some(lineage(i)),
            ..Default::default()
        })
        .collect();
    let stream = tokio_stream::iter(docs);
    client.add_documents(keyed_as(stream, &keys)).await.unwrap();
    // A keyed stream carries one vector per request.
    let batches: Vec<AddVectorsRequest> = rows
        .clone()
        .map(|i| AddVectorsRequest {
            materialized_rows: Vec::new(),
            vectors: fixture.vectors(i..i + 1),
            dim: DIM as u32,
            source_spans: vec![span(i)],
            embedding_model: TEST_MODEL.into(),
            first_row: None,
        })
        .collect();
    let stream = tokio_stream::iter(batches);
    pipestream_search::harness::add_vectors(client, keyed_as(stream, &keys))
        .await
        .unwrap();
}

/// The live reshard tail sends each logged row to its child with that
/// row's own span: a span taken from the wrong place in a logged batch
/// would land on another row's text, or leave a row without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_live_reshard_tail_sends_each_row_its_own_span() {
    use pipestream_search::replication::{
        catch_up_children_once, initialize_live_reshard, LiveChild, LiveSource,
    };
    let fixture = Fixture::new("span-live").await;
    let (_server, source_addr, mut client) = fixture.serve().await;
    let half = ROWS / 2;
    ingest_keyed(&fixture, &mut client, 0..half, key).await;
    flush(&mut client).await;
    let generation =
        reshard::resolve_gen(&pipestream_search::wal::wal_dir(&fixture.index_path)).unwrap();
    let out = fixture.dir.join("live");
    let request = reshard::SplitRequest::new(std::slice::from_ref(&generation), 2, &out)
        .slot_base(1_000_000)
        .slot_stride(1_000_000);
    let baseline =
        reshard::split_stable_logs_with(&request, &mut replay_analyzer(&fixture.analysis)).unwrap();
    let mut children = Vec::new();
    let mut child_clients = Vec::new();
    for image in &baseline.images.children {
        let mut child_config = config(&image.vector_path, &fixture.analysis);
        child_config.slot_offset = image.slot_offset;
        let (addr, _handle) = common::start_opened_node(child_config).await;
        child_clients.push(NodeServiceClient::connect(addr.clone()).await.unwrap());
        children.push(LiveChild {
            addr,
            replica: None,
            hash_lo: image.hash_lo,
            hash_hi: image.hash_hi,
            slot_offset: image.slot_offset,
            base_vectors: 0,
            base_document_slots: 0,
            applied_vectors: 0,
            applied_documents: 0,
        });
    }
    let source = LiveSource {
        addr: source_addr,
        hash_lo: 0,
        hash_hi: u64::MAX,
        cutoff: baseline.source_cutoffs[0].clone(),
    };
    let state = initialize_live_reshard(source, 1, 2, children)
        .await
        .unwrap();
    ingest_keyed(&fixture, &mut client, half..ROWS, key).await;
    let state = catch_up_children_once(&state).await.unwrap();
    let applied: u64 = state.children.iter().map(|c| c.applied_vectors).sum();
    assert_eq!(applied as usize, ROWS - half);
    let mut checked = 0;
    for (image, child) in baseline.images.children.iter().zip(&mut child_clients) {
        flush(child).await;
        checked += check_spans(&segments_root(&image.vector_path));
    }
    assert_eq!(checked, ROWS);
    std::fs::remove_dir_all(&*fixture.dir).ok();
}

/// A crash after the tail sealed on its own and before the next flush:
/// the sealed rows keep their spans, the rows after the seal are not
/// replayed onto sealed rows, and the shard takes the rest of the rows,
/// spans included, after the restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_between_a_seal_and_a_flush_keeps_the_sealed_spans() {
    const SEAL_AT: usize = 64;
    let fixture = Fixture::new("span-crash").await;
    let mut sealing = config(&fixture.index_path, &fixture.analysis);
    sealing.seal_tail_docs = SEAL_AT as u32;
    let (addr, server) = common::start_empty_node(sealing.clone()).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let (shift, scale) = &fixture.calibration;
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, BIT_WIDTH, shift, scale,
        ))
        .await
        .unwrap();
    // The first batch reaches the seal size and seals; the second stays
    // in the open tail, unflushed, when the node dies.
    let sealed = 80;
    add_documents(&mut client, 0..sealed).await;
    add_vectors(
        &mut client,
        fixture.vectors(0..sealed),
        (0..sealed).map(span).collect(),
    )
    .await
    .unwrap();
    add_documents(&mut client, sealed..ROWS).await;
    add_vectors(
        &mut client,
        fixture.vectors(sealed..ROWS),
        (sealed..ROWS).map(span).collect(),
    )
    .await
    .unwrap();
    let before = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!(before.num_vectors as usize, ROWS);
    assert_eq!(check_spans(&segments_root(&fixture.index_path)), sealed);
    drop(client);
    server.abort();
    let _ = server.await;

    let (addr, server) = common::start_opened_node(sealing).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let after = client.health(HealthRequest {}).await.unwrap().into_inner();
    // The unflushed tail is gone and the log is cut back to the seal.
    assert_eq!(
        (after.num_vectors as usize, after.document_slots as usize),
        (sealed, sealed)
    );
    add_documents(&mut client, sealed..ROWS).await;
    let spans = (sealed..ROWS).map(span).collect();
    add_vectors(&mut client, fixture.vectors(sealed..ROWS), spans)
        .await
        .unwrap();
    flush(&mut client).await;
    assert_eq!(check_spans(&segments_root(&fixture.index_path)), ROWS);
    // The log holds each row once, with its span: a split from it
    // rebuilds every row.
    let generation =
        reshard::resolve_gen(&pipestream_search::wal::wal_dir(&fixture.index_path)).unwrap();
    let out = fixture.dir.join("split");
    let request = reshard::SplitRequest::new(std::slice::from_ref(&generation), 2, &out)
        .slot_stride(25_000_000);
    let output =
        reshard::split_logs_with(&request, &mut replay_analyzer(&fixture.analysis)).unwrap();
    let checked: usize = output
        .children
        .iter()
        .map(|child| check_spans(&segments_root(&child.vector_path)))
        .sum();
    assert_eq!(checked, ROWS);
    server.abort();
    std::fs::remove_dir_all(&*fixture.dir).ok();
}

/// A re-placement split built from the logs (the tree path, which
/// replays the WAL row by row rather than copying stored ranges) keeps
/// each row's span on its row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_survive_a_placement_split_built_from_the_logs() {
    use pipestream_search::placement::{PlacementNodeConfig, PlacementTreeConfig};
    let fixture = Fixture::new("span-tree").await;
    let (_server, mut client) = fixture.start().await;
    ingest(&fixture, &mut client).await;
    flush(&mut client).await;
    let node = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.into(),
        cel: cel.map(str::to_string),
        ..Default::default()
    };
    let tree = PlacementTreeConfig {
        column: "placement".into(),
        level_bits: 9,
        nodes: vec![node("low", Some("num < 60")), node("high", None)],
    };
    let generation =
        reshard::resolve_gen(&pipestream_search::wal::wal_dir(&fixture.index_path)).unwrap();
    let out = reshard::split_placement_tree_logs(
        std::slice::from_ref(&generation),
        &tree,
        &fixture.dir.join("tree"),
        &[0, 25_000_000],
        None,
        reshard::TreeSplitOptions::default(),
        &mut replay_analyzer(&fixture.analysis),
    )
    .unwrap();
    assert_eq!(out.placed, [60, 60]);
    let checked: usize = out
        .images
        .children
        .iter()
        .map(|child| check_spans(&segments_root(&child.vector_path)))
        .sum();
    assert_eq!(checked, ROWS);
    std::fs::remove_dir_all(&*fixture.dir).ok();
}
