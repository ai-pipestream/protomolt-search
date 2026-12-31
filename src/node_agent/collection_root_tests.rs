//! Each collection's agent keeps its placed shards under a root of its
//! own, so collections that both have a shard of one id never share files.

use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};

use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::node_service_server::NodeService;
use crate::pb::{AddDocumentsRequest, FlushRequest, HealthRequest};

use super::closed_tests::until;
use super::placed_tests::{data_dir, free_port_run, tcp_free};
use super::{collection_root, NodeAgent, NodeAgentConfig, PlacedShard};

/// An agent of `collection` under `data_dir`, placing from `template`.
pub(super) fn collection_agent(
    data_dir: &Path,
    collection: &str,
    template: &NodeConfig,
) -> NodeAgent {
    agent_over(data_dir, collection, template, Vec::new())
}

/// [`collection_agent`] over `configured` shards.
pub(super) fn agent_over(
    data_dir: &Path,
    collection: &str,
    template: &NodeConfig,
    configured: Vec<super::ServedShard>,
) -> NodeAgent {
    let config = NodeAgentConfig {
        node_id: "a".to_string(),
        control_addr: "http://127.0.0.1:1".to_string(),
        collection: collection.to_string(),
        failure_domain: "rack-a".to_string(),
        data_dir: data_dir.to_path_buf(),
        node_addr: "http://127.0.0.1:1".to_string(),
        advertise_host: "127.0.0.1".to_string(),
        replica_listen: (Ipv4Addr::LOCALHOST, free_port_run()).into(),
        lease_ms: 60_000,
        report_ms: 10_000,
        reconcile_ms: 10_000,
        lag_bound: 0,
        scan_parallel: 1,
        template: NodeConfig {
            collection: collection.to_string(),
            ..template.clone()
        },
        phrase_index: None,
        tls: None,
        max_message_bytes: crate::MAX_MESSAGE_BYTES,
        keepalive: Default::default(),
    };
    NodeAgent::new(config, configured)
}

/// Wait until a stopped agent's listener on `port` is gone.
async fn listener_closes(port: u16) {
    for _ in 0..500 {
        if super::placed_tests::tcp_free(port) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the listener on port {port} stays open");
}

pub(super) fn placement(shard_id: &str, collection: &str) -> PlacedShard {
    PlacedShard {
        shard_id: shard_id.to_string(),
        collection: collection.to_string(),
        leads: true,
        open: true,
        ..Default::default()
    }
}

/// A template whose shards can analyze documents.
async fn analyzing_template() -> NodeConfig {
    let (analysis, _server) = crate::harness::mock_analysis::start_mock_analysis().await;
    NodeConfig {
        analysis_addr: Some(analysis),
        ..NodeConfig::default()
    }
}

fn documents(texts: Vec<String>) -> impl tokio_stream::Stream<Item = AddDocumentsRequest> {
    tokio_stream::iter(texts.into_iter().map(|text| AddDocumentsRequest {
        text,
        ..Default::default()
    }))
}

/// Every file under `dir` with its length, sorted.
pub(super) fn file_sizes(dir: &Path) -> Vec<(PathBuf, u64)> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                let len = std::fs::metadata(&path).unwrap().len();
                out.push((path, len));
            }
        }
    }
    out.sort();
    out
}

/// The documents a served shard holds, by its health.
async fn document_slots(agent: &NodeAgent, shard_id: &str) -> u64 {
    let node = agent.served(shard_id).expect("served").node;
    let health = NodeService::health(&node, tonic::Request::new(HealthRequest {}));
    health.await.unwrap().into_inner().document_slots
}

/// The shard "books" places on a node: 2 documents flushed, then 4 more
/// acknowledged and in its log but not flushed (each over the log's
/// write buffer, so their records are on disk).
async fn books_with_an_unflushed_tail(books: &NodeAgent) {
    books.takes_writes_for(&["s0"]);
    let addr = books.serve_placed(placement("s0", "books")).await.unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let flushed = (0..2).map(|i| format!("alpha {i}")).collect();
    client.add_documents(documents(flushed)).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    let tail = (0..4).map(|i| format!("beta {i} ").repeat(2000)).collect();
    client.add_documents(documents(tail)).await.unwrap();
}

/// The reproduction of the shared directory: collection "films" placing
/// its own "s0" on the node opened the files of "books" and cut its log
/// back to the last flush. Now each has its own files; placing the
/// second leaves every byte of the first as it was, and after a restart
/// each serves the documents it flushed.
#[tokio::test]
async fn two_collections_place_a_shard_of_one_id_on_one_node() {
    let dir = data_dir("collection-roots");
    let template = analyzing_template().await;
    let books = collection_agent(&dir, "books", &template);
    let films = collection_agent(&dir, "films", &template);
    books_with_an_unflushed_tail(&books).await;
    let books_dir = books.shard_dir("s0").unwrap();
    let before = file_sizes(&books_dir);
    assert!(
        before
            .iter()
            .any(|(path, len)| path.to_string_lossy().contains(".wal/") && *len > 8192),
        "the unflushed records are on disk: {before:?}"
    );

    let addr = films.serve_placed(placement("s0", "films")).await.unwrap();
    films.takes_writes_for(&["s0"]);
    let films_dir = films.shard_dir("s0").unwrap();
    assert_ne!(books_dir, films_dir);
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    client
        .add_documents(documents(vec!["gamma".to_string()]))
        .await
        .unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    drop(client);
    assert_eq!(
        file_sizes(&books_dir),
        before,
        "placing films's s0 changed books's files"
    );

    let ports = [&books, &films].map(|agent| agent.placed("s0").unwrap().port);
    books.stop();
    films.stop();
    drop((books, films));
    for port in ports {
        listener_closes(port).await;
    }
    let books = collection_agent(&dir, "books", &template);
    let films = collection_agent(&dir, "films", &template);
    assert_eq!(books.open_placed().await.unwrap(), ["s0"]);
    assert_eq!(films.open_placed().await.unwrap(), ["s0"]);
    assert_eq!(document_slots(&books, "s0").await, 2);
    assert_eq!(document_slots(&films, "s0").await, 1);
    for (agent, collection) in [(&books, "books"), (&films, "films")] {
        let record = PlacedShard::load(&agent.shard_dir("s0").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(record.collection, collection);
        assert_eq!(
            agent.shard_dir("s0").unwrap(),
            dir.join("collection")
                .join(collection)
                .join("shards")
                .join("s0")
        );
    }
    books.stop();
    films.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// The log's collection check runs before the open cuts anything: a node
/// of another collection opening the shard fails by name and leaves every
/// byte, the unflushed records included.
#[tokio::test]
async fn opening_a_shard_of_another_collection_fails_before_any_cut() {
    let dir = data_dir("foreign-log");
    let template = analyzing_template().await;
    let books = collection_agent(&dir, "books", &template);
    books_with_an_unflushed_tail(&books).await;
    let books_dir = books.shard_dir("s0").unwrap();
    books.stop();
    drop(books);
    let before = file_sizes(&books_dir);

    let config = NodeConfig {
        index_path: Some(books_dir.join("shard")),
        collection: "films".to_string(),
        wal: true,
        ..template
    };
    let error = NodeServiceImpl::open(config, None)
        .err()
        .expect("a foreign log fails");
    assert!(
        error.contains("belongs to collection \"books\", but this node serves \"films\""),
        "{error}"
    );
    assert_eq!(
        file_sizes(&books_dir),
        before,
        "the failed open cut the log"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A shard id becomes a directory name: one that is not one plain path
/// component fails by name and creates nothing, and an id that matches a
/// directory of the agent's root ("retired") is just a shard.
#[tokio::test]
async fn shard_ids_that_cannot_name_a_directory_fail() {
    let dir = data_dir("path-ids");
    let agent = collection_agent(&dir, "books", &NodeConfig::default());
    for id in [".", "..", "", "a/b", "../escape", "a\\b", "a\0b"] {
        let error = agent
            .serve_placed(placement(id, "books"))
            .await
            .unwrap_err();
        assert!(
            error.contains(&format!("shard id {id:?}")),
            "{id:?}: {error}"
        );
    }
    assert!(!dir.join("escape").exists());
    agent
        .serve_placed(placement("retired", "books"))
        .await
        .unwrap();
    let marker = super::state::retired_marker(&dir, "books", "retired").unwrap();
    assert_ne!(
        marker.parent().unwrap(),
        agent.shard_dir("retired").unwrap()
    );
    agent.stop();

    for collection in [".", "..", "a/b"] {
        let error = collection_root(&dir, collection).unwrap_err();
        assert!(
            error.contains(&format!("collection name {collection:?}")),
            "{error}"
        );
        assert!(crate::collections::validate_name(collection).is_err());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A new placement fails when its shard id, or its collection's name,
/// differs from one already on the node only by letter case: on a disk
/// that ignores case the two would share one directory.
#[tokio::test]
async fn names_that_differ_only_by_case_fail_a_new_placement() {
    let dir = data_dir("case-twins");
    let books = collection_agent(&dir, "books", &NodeConfig::default());
    books.serve_placed(placement("s0", "books")).await.unwrap();
    let error = books
        .serve_placed(placement("S0", "books"))
        .await
        .unwrap_err();
    assert!(
        error.contains("shard id \"S0\" differs from \"s0\"") && error.contains("letter case"),
        "{error}"
    );
    assert!(books.served("S0").is_none());
    let error = collection_agent(&dir, "Books", &NodeConfig::default())
        .serve_placed(placement("s1", "Books"))
        .await
        .unwrap_err();
    assert!(
        error.contains("collection \"Books\" differs from \"books\""),
        "{error}"
    );
    assert!(!dir.join("collection").join("Books").exists());
    // The same name again is the same shard, not a twin.
    books.serve_placed(placement("s0", "books")).await.unwrap();
    books.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A log that names no collection under a named root closes its shard: the
/// agent always names the log of a shard it places, so the log was put
/// there by hand and is not adopted.
#[tokio::test]
async fn an_unnamed_log_under_a_named_root_closes_its_shard() {
    let dir = data_dir("unnamed-placed-log");
    let books = collection_agent(&dir, "books", &NodeConfig::default());
    books.serve_placed(placement("s0", "books")).await.unwrap();
    let shard_dir = books.shard_dir("s0").unwrap();
    let port = books.placed("s0").unwrap().port;
    books.stop();
    drop(books);
    until("its port is free", || tcp_free(port).then_some(())).await;
    let wal_dir = crate::wal::wal_dir(&shard_dir.join("shard"));
    let (_, gen_dir) = crate::wal::latest_gen(&wal_dir).unwrap().unwrap();
    let mut manifest = crate::wal::read_manifest(&gen_dir).unwrap();
    assert_eq!(manifest.collection, "books");
    manifest.collection.clear();
    crate::wal::write_manifest(&gen_dir, &manifest).unwrap();
    let again = collection_agent(&dir, "books", &NodeConfig::default());
    assert_eq!(again.open_placed().await, Ok(Vec::new()));
    let error = &again.closed_shards()["s0"].reason;
    assert!(
        error.contains("names no collection, but it is under the root of collection \"books\""),
        "{error}"
    );
    let manifest = crate::wal::read_manifest(&gen_dir).unwrap();
    assert_eq!(manifest.collection, "", "the failed open adopted the log");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A split's marker is under its collection's root: books' marker for a
/// configured s0 takes books' s0 out of service and leaves films' s0
/// serving.
#[test]
fn a_split_marker_takes_out_only_its_collections_shard() {
    let dir = data_dir("marker-per-collection");
    let marker = super::state::retired_marker(&dir, "books", "s0").unwrap();
    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
    std::fs::write(&marker, "split by action 1\n").unwrap();
    let served = |collection: &str| {
        let node = NodeServiceImpl::new(None, NodeConfig::default());
        let configured = vec![super::ServedShard::configured(
            "s0",
            node,
            "http://127.0.0.1:1",
            None,
        )];
        agent_over(&dir, collection, &NodeConfig::default(), configured).shard_ids()
    };
    assert!(served("books").is_empty(), "books' split-out s0 serves");
    assert_eq!(served("films"), ["s0"]);
    assert_eq!(served(""), ["s0"]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The offline slot-limit step writes the named collection's record
/// only.
#[test]
fn the_slot_limit_step_writes_only_the_named_collections_shard() {
    let dir = data_dir("slot-limit-per-collection");
    for collection in ["books", ""] {
        let shard = collection_root(&dir, collection)
            .unwrap()
            .join("shards")
            .join("s0");
        std::fs::create_dir_all(&shard).unwrap();
        placement("s0", collection).write(&shard).unwrap();
    }
    let set = super::set_placed_slot_limit(&dir, "books", "s0", 8192).unwrap();
    assert_eq!(set.slot_limit, Some(8192));
    let load = |collection: &str| {
        let shard = collection_root(&dir, collection)
            .unwrap()
            .join("shards")
            .join("s0");
        PlacedShard::load(&shard).unwrap().unwrap().slot_limit
    };
    assert_eq!(load("books"), Some(8192));
    assert_eq!(load(""), None, "the unnamed collection's s0 was written");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A record of another collection is not served, whether it is found under
/// this collection's root at the open or handed to this agent to place.
#[tokio::test]
async fn a_record_of_another_collection_is_not_served() {
    let dir = data_dir("foreign-record");
    let books = collection_agent(&dir, "books", &NodeConfig::default());
    let error = books
        .serve_placed(placement("s0", "films"))
        .await
        .unwrap_err();
    assert!(
        error.contains(
            "of collection \"films\" cannot be placed by the agent of collection \"books\""
        ),
        "{error}"
    );
    let shard = books.shard_dir("s1").unwrap();
    std::fs::create_dir_all(&shard).unwrap();
    placement("s1", "films").write(&shard).unwrap();
    assert_eq!(books.open_placed().await, Ok(Vec::new()));
    let error = &books.closed_shards()["s1"].reason;
    assert!(
        error.contains(
            "names collection \"films\", but it is under the root of collection \"books\""
        ),
        "{error}"
    );
    assert!(books.shard_ids().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}
