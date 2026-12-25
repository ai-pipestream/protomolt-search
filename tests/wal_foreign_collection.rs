//! A shard log of another collection fails every open before the open
//! cuts it: the records past the last flush marker are the other
//! collection's acknowledged writes, and cutting them would drop them.

#[path = "common/dir.rs"]
mod dir;
#[path = "common/wal_manifest.rs"]
mod wal_manifest;

use std::path::{Path, PathBuf};

use dir::tempdir;
use pipestream_search::analyzer::NATIVE_ANALYSIS_BACKEND;
use pipestream_search::config::ShardConfig;
use pipestream_search::node::{refuse_unnamed_logs, NodeConfig, NodeServiceImpl};
use pipestream_search::pb::wal::{wal_record, LoggedAddDocuments};
use pipestream_search::wal::{self, WalManifest};

fn manifest(collection: &str) -> WalManifest {
    WalManifest {
        collection: collection.to_string(),
        ..wal_manifest::wal_manifest(0, 4)
    }
}

fn config(collection: &str, index_path: &Path) -> NodeConfig {
    NodeConfig {
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        collection: collection.to_string(),
        index_path: Some(index_path.to_path_buf()),
        wal: true,
        wal_buckets: 4,
        ..Default::default()
    }
}

/// A log of collection b with records past its durable point (no flush
/// marker): the records an open under sealed rows 0 would cut.
fn foreign_log(dir: &Path) -> PathBuf {
    let index_path = dir.join("shard.tv");
    let mut writer = wal::open_or_create(&wal::wal_dir(&index_path), 0, manifest("b")).unwrap();
    for first_id in 0..4 {
        writer
            .append(wal_record::Op::AddDocuments(LoggedAddDocuments {
                first_id,
                ..Default::default()
            }))
            .unwrap();
    }
    writer.flush().unwrap();
    drop(writer);
    index_path
}

/// The size of each bucket file of the log's newest generation.
fn bucket_sizes(index_path: &Path) -> Vec<u64> {
    let (_, gen_dir) = wal::latest_gen(&wal::wal_dir(index_path))
        .unwrap()
        .expect("a generation");
    (0..4)
        .map(|bucket| std::fs::metadata(wal::bucket_path(&gen_dir, bucket)).map_or(0, |m| m.len()))
        .collect()
}

fn assert_names_both(message: &str) {
    assert!(
        message.contains("belongs to collection \"b\"") && message.contains("serves \"a\""),
        "{message}"
    );
}

/// The log's own open: an error, and no byte cut.
#[test]
fn the_log_open_fails_before_it_cuts() {
    let dir = tempdir("foreign-wal-open");
    let index_path = foreign_log(&dir);
    let before = bucket_sizes(&index_path);
    assert!(
        before.iter().sum::<u64>() > 0,
        "the log holds records: {before:?}"
    );
    let error = wal::open_or_create(&wal::wal_dir(&index_path), 0, manifest("a"))
        .err()
        .expect("the open of another collection's log fails");
    assert_names_both(&error.to_string());
    assert_eq!(
        bucket_sizes(&index_path),
        before,
        "the failed open cut the log"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// `NodeServiceImpl::open` returns the error, and no byte is cut.
#[test]
fn a_node_open_fails_with_an_error_before_any_cut() {
    let dir = tempdir("foreign-wal-node-open");
    let index_path = foreign_log(&dir);
    let before = bucket_sizes(&index_path);
    let message = NodeServiceImpl::open(config("a", &index_path), None)
        .err()
        .unwrap_or_else(|| String::from("opened"));
    assert_names_both(&message);
    assert_eq!(
        bucket_sizes(&index_path),
        before,
        "the failed open cut the log"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The direct constructor panics with the error, as it does on every
/// open error, and still cuts no byte first.
#[test]
fn the_direct_constructor_panics_before_any_cut() {
    let dir = tempdir("foreign-wal-new");
    let index_path = foreign_log(&dir);
    let before = bucket_sizes(&index_path);
    let config = config("a", &index_path);
    let panic = std::panic::catch_unwind(move || NodeServiceImpl::new(None, config))
        .err()
        .expect("the constructor panics");
    let message = panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default();
    assert_names_both(&message);
    assert_eq!(
        bucket_sizes(&index_path),
        before,
        "the constructor cut the log"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A configured shard of `collection` over `index_path`, with a log.
fn shard(collection: &str, index_path: &Path) -> ShardConfig {
    let mut args = vec![
        "--role=node".to_string(),
        "--allow-plaintext".to_string(),
        format!("--index={}", index_path.display()),
        "--vector-field=body".to_string(),
    ];
    args.extend(
        [
            "--vector-embedding-model=test-model",
            "--vector-embedding-dims=128",
            "--vector-embedding-similarity=dot_product",
            "--vector-embedding-normalize=false",
        ]
        .map(String::from),
    );
    let mut shard = pipestream_search::config::parse(&args)
        .expect("a node configuration")
        .shards
        .remove(0);
    shard.collection = collection.to_string();
    shard
}

/// A log that names no collection is adopted by a node of one
/// collection, and fails a node of several before any shard opens.
#[test]
fn an_unnamed_log_fails_a_node_of_several_collections() {
    let dir = tempdir("unnamed-wal-several");
    let legacy = dir.join("legacy.tv");
    drop(wal::open_or_create(&wal::wal_dir(&legacy), 0, manifest("")).unwrap());
    let other = dir.join("other.tv");
    let one = [shard("a", &legacy)];
    refuse_unnamed_logs(&one).expect("one collection adopts the log");
    let several = [shard("a", &legacy), shard("b", &other)];
    let error = refuse_unnamed_logs(&several).unwrap_err();
    assert!(
        error.contains("names no collection") && error.contains("{\"a\", \"b\"}"),
        "{error}"
    );
    let manifest = wal::read_manifest(&wal::latest_gen(&wal::wal_dir(&legacy)).unwrap().unwrap().1);
    assert_eq!(manifest.unwrap().collection, "", "the check wrote the log");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The serving binary runs the same check before it opens a shard or
/// listens: a node of collections a and b, whose shard of a has a log
/// that names none, ends with the error, and the log keeps no name.
#[cfg(unix)]
#[test]
fn the_binary_refuses_an_unnamed_log_on_a_node_of_several_collections() {
    use pipestream_search::test_support::{without_core_files, ForkGuarded as _};
    let dir = tempdir("unnamed-wal-binary");
    let legacy = dir.join("a.tv");
    drop(wal::open_or_create(&wal::wal_dir(&legacy), 0, manifest("")).unwrap());
    let port = |_| {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let ports: Vec<u16> = (0..2).map(port).collect();
    let mut body = String::from("role = \"node\"\nallow_plaintext = true\n");
    for (i, (collection, index)) in [("a", legacy.clone()), ("b", dir.join("b.tv"))]
        .into_iter()
        .enumerate()
    {
        body.push_str(&format!(
            "[[shards]]\ncollection = \"{collection}\"\nlisten = \"127.0.0.1:{}\"\n\
             index = \"{}\"\nwal = true\nvector_field = \"body\"\n\
             [shards.vector_embedding]\nmodel = \"m\"\ndims = 8\n\
             similarity = \"dot_product\"\nnormalize = false\n",
            ports[i],
            index.display()
        ));
    }
    let config = dir.join("node.toml");
    std::fs::write(&config, body).unwrap();
    let log = dir.join("node.log");
    let mut process = without_core_files(env!("CARGO_BIN_EXE_pipestream-search"))
        .arg(format!("--config={}", config.display()))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn_guarded()
        .expect("spawn pipestream-search");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let status = loop {
        if let Some(status) = process.try_wait().unwrap() {
            break status;
        }
        if std::time::Instant::now() > deadline {
            let _ = process.kill();
            let _ = process.wait();
            panic!(
                "the node kept running: {}",
                std::fs::read_to_string(&log).unwrap()
            );
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    let said = std::fs::read_to_string(&log).unwrap();
    assert!(!status.success(), "the node exited cleanly: {said}");
    assert!(said.contains("names no collection"), "{said}");
    assert!(!said.contains("listening on"), "a listener started: {said}");
    let manifest = wal::read_manifest(&wal::latest_gen(&wal::wal_dir(&legacy)).unwrap().unwrap().1);
    assert_eq!(manifest.unwrap().collection, "", "the start wrote the log");
    assert!(!dir.join("b.tv.wal").exists(), "shard b was opened");
    let _ = std::fs::remove_dir_all(&dir);
}
