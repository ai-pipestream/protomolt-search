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
        "--node-id=a".to_string(),
        "--control-addr=http://127.0.0.1:1".to_string(),
        format!("--data-dir={}", dir.join("data").display()),
    ]);
    args
}

async fn write_a_row(addr: &str) -> Result<(), tonic::Status> {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let row = AddVectorsRequest::vectors_only(unit_vectors(1, DIM, 0x5EED), 0);
    let added = client.add_vectors(tokio_stream::iter([row])).await;
    added.map(|_| ())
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
        let (port, coord) = (free_port(), format!("127.0.0.1:{}", free_port()));
        let node = format!("127.0.0.1:{port}");
        let http = format!("http://{node}");
        let process = Proc::spawn(&member_args(port, &dir));
        let _coordinator = Proc::spawn(&[
            "--role=coordinator".into(),
            format!("--coord-listen={coord}"),
            format!("--nodes={node}"),
        ]);
        wait_ready(&node).await;
        let corpus = unit_vectors(ROWS, DIM, 0x9C33_0002);
        let (shift, scale) = common::fit_calibration(DIM, BIT_WIDTH, &corpus);
        let backend =
            pipestream_search::harness::embedded_backend_request(DIM, BIT_WIDTH, &shift, &scale);
        let mut client = NodeServiceClient::connect(http.clone()).await.unwrap();
        client.configure_vector_backend(backend).await.unwrap();
        add_vectors(&http, corpus.clone()).await;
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
