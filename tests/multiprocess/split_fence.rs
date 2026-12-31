//! A configured shard that a split has replaced, or is about to, served by
//! the real binary again: the process opens its shards before it asks the
//! control plane anything, and here there is none that would answer.

use super::*;
use pipestream_search::node_agent::{SplitChild, SplitState};

const ROWS: usize = 200;

/// What the split left on disk, and what a refused write has to name.
struct Left {
    name: &'static str,
    write: fn(&Path),
    named: &'static str,
}

const LEFT: [Left; 2] = [
    Left {
        name: "fenced",
        write: |data| {
            let child = |id: &str| SplitChild {
                shard_id: id.to_string(),
                ..Default::default()
            };
            let state = SplitState {
                action_id: 7,
                shard_id: "s0".to_string(),
                children: vec![child("s0-0"), child("s0-1")],
                built: true,
                fenced: true,
                ..Default::default()
            };
            state.write(&data.join("unnamed/splits/s0")).unwrap();
        },
        named: "s0-0 and s0-1",
    },
    // As the builds before this one wrote it.
    Left {
        name: "retired",
        write: |data| {
            let markers = data.join("unnamed/retired");
            std::fs::create_dir_all(&markers).unwrap();
            std::fs::write(markers.join("s0"), "split by action 7\n").unwrap();
        },
        named: "split by action 7",
    },
];

fn member_args(port: u16, dir: &Path) -> Vec<String> {
    let mut args = node_args(port, &dir.join("s0.tv"), 0);
    args.extend([
        "--shard-id=s0".to_string(),
        "--hash-lo=0".to_string(),
        format!("--hash-hi={}", u64::MAX),
    ]);
    args.extend(membership_args(dir));
    args
}

fn membership_args(dir: &Path) -> [String; 3] {
    [
        "--node-id=a".to_string(),
        "--control-addr=http://127.0.0.1:1".to_string(),
        format!("--data-dir={}", dir.join("data").display()),
    ]
}

async fn write_a_row(addr: &str) -> Result<(), tonic::Status> {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let row = AddVectorsRequest::vectors_only(
        unit_vectors(1, DIM, 0x5EED),
        0,
        "multiprocess-unit-vectors",
    );
    let added = pipestream_search::harness::add_vectors(&client, tokio_stream::iter([row])).await;
    added.map(|_| ())
}

/// Give the shard at `addr` a vector backend and its first rows.
async fn store_rows(addr: &str) -> Vec<f32> {
    let corpus = unit_vectors(ROWS, DIM, 0x9C33_0002);
    let (shift, scale) = common::fit_calibration(DIM, BIT_WIDTH, &corpus);
    let backend =
        pipestream_search::harness::embedded_backend_request(DIM, BIT_WIDTH, &shift, &scale);
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    client.configure_vector_backend(backend).await.unwrap();
    add_vectors(addr, corpus.clone()).await;
    corpus
}

/// A directory with a shard that got its rows at a time without a control plane.
#[cfg(unix)]
async fn with_rows(name: &str) -> PathBuf {
    let dir = test_dir(name);
    let held = common::held_port::hold();
    let process = Proc::spawn(&node_args(held.addr.port(), &dir.join("s0.tv"), 0));
    wait_ready(&held.addr.to_string()).await;
    store_rows(&format!("http://{}", held.addr)).await;
    process.terminate();
    dir
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_configured_shard_that_was_split_starts_closed_and_readable() {
    for left in LEFT {
        let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "split_{}_{}",
            left.name,
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        // Held until the turn ends: the node binds its own twice.
        let (held, held_coord) = (common::held_port::hold(), common::held_port::hold());
        let (port, coord) = (held.addr.port(), held_coord.addr);
        let node = held.addr.to_string();
        let http = format!("http://{node}");
        // The rows are from a time without a control plane: under one, a shard takes
        // writes only with a lease, and a new one stays closed until its node has
        // asked the plane. Here there is none.
        let process = Proc::spawn(&node_args(port, &dir.join("s0.tv"), 0));
        let _coordinator = Proc::spawn(&[
            "--role=coordinator".into(),
            format!("--coord-listen={coord}"),
            format!("--nodes={node}"),
        ]);
        wait_ready(&node).await;
        let corpus = store_rows(&http).await;
        let query = &corpus[..DIM];
        let before = coordinator_topk(&format!("http://{coord}"), query, 10).await;
        assert_eq!(before.len(), 10);
        process.terminate();

        (left.write)(&dir.join("data"));
        let _process = Proc::spawn(&member_args(port, &dir));
        wait_ready(&node).await;
        let refused = write_a_row(&http).await.expect_err(left.name);
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        for named in ["\"s0\"", left.named] {
            assert!(refused.message().contains(named), "{refused}");
        }
        let after = coordinator_topk(&format!("http://{coord}"), query, 10).await;
        assert_eq!(after, before, "{}", left.name);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Nobody may find a shard empty whose node cannot ask which rows it should have.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_shard_is_closed_while_the_control_plane_is_away() {
    let dir = test_dir("new_shard");
    let held = common::held_port::hold();
    let _process = Proc::spawn(&member_args(held.addr.port(), &dir));
    let node = held.addr.to_string();
    wait_ready(&node).await;
    let refused = write_a_row(&format!("http://{node}")).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    let why = "has not read yet whether the control plane knows of its rows";
    assert!(refused.message().contains(why), "{refused}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The process opens its shards one after the other, and starts its agent after
/// the last. The second shard here never opens, so only what comes before the
/// listener of the first one can have closed that one.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_is_closed_before_it_listens() {
    let [fenced, _] = LEFT;
    let range = format!("hash_lo = 0\nhash_hi = {}\n", i64::MAX);
    let dir = with_rows("split_listens").await;
    (fenced.write)(&dir.join("data"));
    let split = written_before_the_agent(&dir, &range).await;
    let refused = split.unwrap_err();
    assert!(refused.message().contains(fenced.named), "{refused}");
    // Another node can have a shard that was not split, and more of its rows than
    // this one: none, or those from a time without a control plane.
    let new = written_before_the_agent(&test_dir("new_listens"), &range).await;
    let refused = new.unwrap_err();
    let not_asked = "has not read yet whether the control plane knows of its rows";
    assert!(refused.message().contains(not_asked), "{refused}");
    let whole = written_before_the_agent(&with_rows("whole_listens").await, &range).await;
    let refused = whole.unwrap_err();
    let no_lease = "has no lease from its control plane yet";
    assert!(refused.message().contains(no_lease), "{refused}");
    // The plane does not know a shard without a range, so no other node has it.
    // It is open, and all that the row lacks is a vector backend.
    let unknown = written_before_the_agent(&test_dir("unknown_listens"), "").await;
    let refused = unknown.unwrap_err();
    let no_backend = "no index or calibration yet";
    assert!(refused.message().contains(no_backend), "{refused}");
}

/// Write a row to the shard in `dir`, whose process has no agent yet. `range` is
/// what its configuration says of its keys.
#[cfg(unix)]
async fn written_before_the_agent(dir: &Path, range: &str) -> Result<(), tonic::Status> {
    // Whoever reads a pipe waits for somebody who writes into it.
    let pipe = dir.join("pipe");
    let made = Command::new("mkfifo").arg(&pipe).status();
    assert!(made.unwrap().success());
    let shard = |id: &str, port: u16, slot_offset: u64, index: &Path| {
        format!(
            "[[shards]]\nshard_id = \"{id}\"\nlisten = \"127.0.0.1:{port}\"\n\
             slot_offset = {slot_offset}\nindex = \"{}\"\n{range}",
            index.display()
        )
    };
    let (held, never_bound) = (common::held_port::hold(), common::held_port::hold());
    let port = held.addr.port();
    let shards = [
        shard("s0", port, 0, &dir.join("s0.tv")),
        shard("s1", never_bound.addr.port(), 1 << 20, &pipe),
    ];
    let config = dir.join("node.toml");
    std::fs::write(&config, shards.concat()).unwrap();
    // What describes a single shard would take the place of the two.
    let of_one_shard = ["--node-listen=", "--index=", "--slot-offset="];
    let mut args = node_args(port, &pipe, 0);
    args.retain(|arg| !of_one_shard.iter().any(|name| arg.starts_with(name)));
    args.push(format!("--config={}", config.display()));
    args.extend(membership_args(dir));

    let _process = Proc::spawn(&args);
    let node = held.addr.to_string();
    wait_ready(&node).await;
    let written = write_a_row(&format!("http://{node}")).await;
    std::fs::remove_dir_all(dir).unwrap();
    written
}
