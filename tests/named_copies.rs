//! A shard's log goes to its own copies and children only: another shard that
//! answers at the address of either end, before a copy or in the middle of
//! one, neither gives nor gets a row.

mod common;
#[path = "common/scratch.rs"]
mod scratch;

use std::path::Path;

use common::faulty_node::{serve_faulty, Faults};
use common::older_node::serve_older;
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{
    embedded_backend_request, test_embedding, unit_vectors, TEST_MODEL,
};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{AddDocumentsRequest, AddVectorsRequest, FlushRequest, HealthRequest};
use pipestream_search::replication::{
    catch_up_children_once, encode_stable_keys, initialize_live_reshard, sync_once, LiveChild,
    LiveReshardState, LiveSource, ReplicaCursor, STABLE_KEYS_METADATA,
};
use pipestream_search::reshard::WalCutoff;
use scratch::{scratch_path, ScratchPath};
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::Request;

const DIM: usize = 8;
const FIRST_ID: u64 = 1_000;
const CHILD_ID: u64 = 5_000;

fn test_root(name: &str) -> ScratchPath {
    let root = scratch_path(&format!("named-copies-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// The empty shard of `collection` whose ids start at `slot_offset`, stored
/// under `root` as `name`.
fn shard(root: &Path, name: &str, collection: &str, slot_offset: u64) -> NodeServiceImpl {
    let config = NodeConfig {
        index_path: Some(root.join(format!("{name}.tv"))),
        collection: collection.into(),
        slot_offset,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        vector_embedding: test_embedding(DIM),
        wal: true,
        ..Default::default()
    };
    NodeServiceImpl::open(config, None).unwrap()
}

async fn connect(addr: &str) -> NodeServiceClient<Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

/// Give the shard at `addr` its vector backend.
async fn calibrate(addr: &str) {
    let backend = embedded_backend_request(DIM, 4, &[0.0; DIM], &[1.0; DIM]);
    let mut client = connect(addr).await;
    client.configure_vector_backend(backend).await.unwrap();
}

/// A calibrated shard behind faults of its own.
struct Served {
    addr: String,
    faults: Faults,
}

async fn serve(node: NodeServiceImpl) -> Served {
    let faults = Faults::default();
    let (addr, _server) = serve_faulty(node, faults.clone()).await;
    calibrate(&addr).await;
    Served { addr, faults }
}

/// `message` as a stream of one row, under a stable key.
fn keyed<T>(row: u64, message: T) -> Request<tokio_stream::Iter<std::array::IntoIter<T, 1>>> {
    let keys = encode_stable_keys(&[format!("row-{row}").into_bytes()]).unwrap();
    let mut request = Request::new(tokio_stream::iter([message]));
    let metadata = request.metadata_mut();
    metadata.insert_bin(STABLE_KEYS_METADATA, MetadataValue::from_bytes(&keys));
    request
}

/// Write and seal `rows` rows, each a document and its vector.
async fn write(addr: &str, rows: u64) {
    let mut client = connect(addr).await;
    for row in 0..rows {
        let document = AddDocumentsRequest {
            text: format!("text of row {row}"),
            analysis: Some(body_spec()),
            ..Default::default()
        };
        client.add_documents(keyed(row, document)).await.unwrap();
        let vector =
            AddVectorsRequest::vectors_only(unit_vectors(1, DIM, row + 1), DIM as u32, TEST_MODEL);
        pipestream_search::harness::add_vectors(&client, keyed(row, vector))
            .await
            .unwrap();
    }
    client.flush(FlushRequest {}).await.unwrap();
}

async fn rows(addr: &str) -> u64 {
    let health = connect(addr).await.health(HealthRequest {}).await.unwrap();
    let health = health.into_inner();
    health.num_vectors.max(health.document_slots)
}

fn cursor(primary: &str, replica: &str) -> ReplicaCursor {
    ReplicaCursor {
        primary: primary.into(),
        replica: replica.into(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_takes_the_log_of_its_own_shard_and_of_no_other() {
    let root = test_root("replica");
    let primary = serve(shard(&root, "primary", "law", FIRST_ID)).await;
    write(&primary.addr, 3).await;
    for (name, collection, slot_offset) in [
        ("other-shard", "law", 0),
        ("other-collection", "news", FIRST_ID),
        ("unnamed-collection", "", FIRST_ID),
    ] {
        let other = serve(shard(&root, name, collection, slot_offset)).await;
        let refused = sync_once(&cursor(&primary.addr, &other.addr)).await;
        let why = refused.expect_err(name);
        let names = format!("node {}: it is the shard whose ids start at", other.addr);
        assert!(why.starts_with(&names), "{name}: {why}");
        assert_eq!(rows(&other.addr).await, 0, "{name}");
    }
    let replica = serve(shard(&root, "replica", "law", FIRST_ID)).await;
    let synced = sync_once(&cursor(&primary.addr, &replica.addr)).await;
    synced.unwrap();
    assert_eq!(rows(&replica.addr).await, 3);
}

/// Both ends answer as the shard at first, and one of them is another node by
/// the time the log is read or written. The other node holds the same ids of
/// another collection, so nothing but the name tells them apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_end_that_is_swapped_in_the_middle_of_a_copy_neither_gives_nor_gets_rows() {
    let root = test_root("swapped");
    for (rpc, of_primary, passed) in [
        ("ReadWal", true, 0),
        ("AddDocuments", false, 0),
        ("AddVectors", false, 0),
        ("Flush", false, 0),
        // The first says which shard it is, the second what it holds in the
        // end.
        ("Health", false, 1),
    ] {
        let name = |end: &str| format!("{rpc}-{end}");
        let primary = serve(shard(&root, &name("primary"), "law", FIRST_ID)).await;
        write(&primary.addr, 3).await;
        let replica = serve(shard(&root, &name("replica"), "law", FIRST_ID)).await;
        // The other shard has rows of its own, as many as the primary.
        let other = shard(&root, &name("other"), "news", FIRST_ID);
        let direct = serve(other.clone()).await;
        write(&direct.addr, 3).await;

        let swapped = match of_primary {
            true => &primary,
            false => &replica,
        };
        let faults = swapped.faults.clone();
        let swap = async move { faults.restart_as(other) };
        swapped.faults.change_after(rpc, passed, swap);
        let refused = sync_once(&cursor(&primary.addr, &replica.addr)).await;
        assert!(swapped.faults.changed(), "{rpc}: the other node came up");
        let why = refused.expect_err(rpc);
        assert!(why.contains("the call is meant for"), "{rpc}: {why}");
        assert_eq!(rows(&direct.addr).await, 3, "{rpc}");
        if of_primary {
            assert_eq!(rows(&replica.addr).await, 0);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_is_copied_to_or_from_a_node_that_does_not_check_which_shard_is_meant() {
    let root = test_root("older");
    let primary = serve(shard(&root, "primary", "law", FIRST_ID)).await;
    write(&primary.addr, 3).await;
    let (older, _server) = serve_older(shard(&root, "older", "law", FIRST_ID)).await;
    calibrate(&older).await;
    let replica = serve(shard(&root, "replica", "law", FIRST_ID)).await;
    for (from, to) in [(&primary.addr, &older), (&older, &replica.addr)] {
        let why = sync_once(&cursor(from, to)).await.unwrap_err();
        let silent = format!("node {older}: it does not say which shard it is");
        assert!(why.starts_with(&silent), "{why}");
        assert_eq!(rows(to).await, 0);
    }
}

/// The whole hash space of the source goes to one child, from the start of
/// the source's log.
async fn reshard(source: &str, child: &str, child_id: u64) -> Result<LiveReshardState, String> {
    let health = connect(source).await.health(HealthRequest {}).await;
    let health = health.unwrap().into_inner();
    let source = LiveSource {
        addr: source.into(),
        hash_lo: 0,
        hash_hi: u64::MAX,
        cutoff: WalCutoff {
            generation: health.wal_generation,
            high_watermark: 0,
            log_id: health.wal_log_id,
        },
    };
    let child = LiveChild {
        addr: child.into(),
        replica: None,
        hash_lo: 0,
        hash_hi: u64::MAX,
        slot_offset: child_id,
        base_vectors: 0,
        base_document_slots: 0,
        applied_vectors: 0,
        applied_documents: 0,
    };
    initialize_live_reshard(source, 1, 2, vec![child]).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_reshard_starts_only_with_the_children_it_names() {
    let root = test_root("children");
    let source = serve(shard(&root, "source", "law", FIRST_ID)).await;
    write(&source.addr, 3).await;
    let elsewhere = serve(shard(&root, "elsewhere", "law", CHILD_ID + 1)).await;
    let foreign = serve(shard(&root, "foreign", "news", CHILD_ID)).await;
    let twin = serve(shard(&root, "twin", "law", FIRST_ID)).await;
    let (older, _server) = serve_older(shard(&root, "older", "law", CHILD_ID)).await;
    for (child, child_id, why) in [
        (&elsewhere.addr, CHILD_ID, "ids start at 5001"),
        (&foreign.addr, CHILD_ID, "collection \"news\""),
        (&twin.addr, FIRST_ID, "give the children first ids of their"),
        (&older, CHILD_ID, "does not say which shard it is"),
    ] {
        let refused = reshard(&source.addr, child, child_id).await.unwrap_err();
        assert!(refused.contains(why), "{refused}");
    }
}

/// Between two rounds, or in the middle of one, another node comes up at the
/// address of the child or of the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_reshard_goes_on_only_with_the_shards_it_started_with() {
    let root = test_root("rounds");
    for (number, (rpc, passed, of_source, collection, slot_offset)) in [
        ("Health", 0, false, "news", CHILD_ID),
        ("Health", 0, false, "law", CHILD_ID + 1),
        ("AddDocuments", 0, false, "news", CHILD_ID),
        ("AddVectors", 0, false, "news", CHILD_ID),
        ("Flush", 0, false, "news", CHILD_ID),
        // What the child holds at the end of the round.
        ("Health", 1, false, "news", CHILD_ID),
        ("Health", 0, true, "law", FIRST_ID + 1),
        ("Health", 0, true, "news", FIRST_ID),
        ("ReadWal", 0, true, "news", FIRST_ID),
    ]
    .into_iter()
    .enumerate()
    {
        let name = |part: &str| format!("{number}-{part}");
        let source = serve(shard(&root, &name("source"), "law", FIRST_ID)).await;
        write(&source.addr, 3).await;
        let child = serve(shard(&root, &name("child"), "law", CHILD_ID)).await;
        let state = reshard(&source.addr, &child.addr, CHILD_ID).await.unwrap();
        let other = shard(&root, &name("other"), collection, slot_offset);
        let direct = serve(other.clone()).await;
        write(&direct.addr, 3).await;

        let swapped = if of_source { &source } else { &child };
        let faults = swapped.faults.clone();
        let swap = async move { faults.restart_as(other) };
        swapped.faults.change_after(rpc, passed, swap);
        let refused = catch_up_children_once(&state).await;
        let when = format!("{rpc} {passed}, {collection:?} from {slot_offset}");
        assert!(swapped.faults.changed(), "{when}: the other node came up");
        let why = refused.expect_err(&when);
        assert!(
            why.contains("the shard whose ids start at"),
            "{when}: {why}"
        );
        assert_eq!(rows(&direct.addr).await, 3, "{when}");
        if of_source {
            assert_eq!(rows(&child.addr).await, 0, "{when}");
        }
    }
}

/// A state recorded before the source's first id was, as a node agent finds
/// it when it is upgraded in the middle of a split.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_state_without_the_sources_first_id_goes_on_and_gets_it() {
    let root = test_root("older-state");
    let source = serve(shard(&root, "source", "law", FIRST_ID)).await;
    write(&source.addr, 3).await;
    let child = serve(shard(&root, "child", "law", CHILD_ID)).await;
    let state = reshard(&source.addr, &child.addr, CHILD_ID).await.unwrap();
    assert_eq!(state.source_slot_offset, Some(FIRST_ID));
    let recorded = root.join("live.toml");
    state.write(&recorded).unwrap();
    let text = std::fs::read_to_string(&recorded).unwrap();
    let older: Vec<&str> = text.lines().collect();
    let kept = older.iter().filter(|line| !line.starts_with("source_slot"));
    let kept: Vec<&str> = kept.copied().collect();
    assert_eq!(kept.len() + 1, older.len());
    std::fs::write(&recorded, kept.join("\n")).unwrap();

    let older = LiveReshardState::load(&recorded).unwrap();
    assert_eq!(older.source_slot_offset, None);
    let caught_up = catch_up_children_once(&older).await.unwrap();
    assert_eq!(caught_up.source_slot_offset, Some(FIRST_ID));
    assert_eq!(rows(&child.addr).await, 3);
}

/// The log check and the shard check refuse apart: a replica of the right
/// shard is still refused a log it does not follow, and a cursor written
/// before log identities.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_of_the_shard_is_refused_a_log_it_does_not_follow() {
    let root = test_root("log-check");
    let primary = serve(shard(&root, "primary", "law", FIRST_ID)).await;
    write(&primary.addr, 3).await;
    let replica = serve(shard(&root, "replica", "law", FIRST_ID)).await;
    let synced = sync_once(&cursor(&primary.addr, &replica.addr))
        .await
        .unwrap();
    assert!(synced.clock > 0 && !synced.log_id.is_empty(), "{synced:?}");
    write(&primary.addr, 2).await;
    let other_log = ReplicaCursor {
        log_id: "another-log".into(),
        ..synced.clone()
    };
    sync_once(&other_log).await.expect_err("another log");
    let unnamed = ReplicaCursor {
        log_id: String::new(),
        ..synced.clone()
    };
    let why = sync_once(&unnamed).await.expect_err("no log named");
    assert!(why.contains("names no log"), "{why}");
    assert_eq!(rows(&replica.addr).await, 3);
    sync_once(&synced).await.unwrap();
    assert_eq!(rows(&replica.addr).await, 5);
}
