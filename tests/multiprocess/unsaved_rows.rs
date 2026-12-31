//! A stop that loses rows says so, and does not end like one that keeps them.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_that_loses_rows_ends_as_a_failure() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("unsaved_rows");
    for (name, change, is_kept) in [
        ("kept", None, true),
        ("no-last-flush", Some("--save-on-shutdown=false"), false),
        ("no-log", Some("the log's folder is gone"), false),
    ] {
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let held = held_port::hold();
        let port = held.addr.port();
        let index = dir.join("shard.tv");
        let mut args = node_args(port, &index, 0);
        args.extend(change.filter(|it| it.starts_with("--")).map(String::from));
        let said = dir.join("said");
        let node = Proc::spawn_reporting(&args, std::fs::File::create(&said).unwrap());
        let addr = format!("127.0.0.1:{port}");
        wait_ready(&addr).await;
        let addr = format!("http://{addr}");
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let vectors = unit_vectors(40, DIM, 3);
        let (shift, scale) = common::fit_calibration(DIM, BIT_WIDTH, &vectors);
        let calibration =
            pipestream_search::harness::embedded_backend_request(DIM, BIT_WIDTH, &shift, &scale);
        client.configure_vector_backend(calibration).await.unwrap();
        add_vectors(&addr, vectors).await;
        if name == "no-log" {
            // Neither a segment nor a record can be written.
            std::fs::remove_dir_all(&dir).unwrap();
            std::fs::write(&dir, "").unwrap();
        }
        let ended = node.ended();
        assert_eq!(ended.success(), is_kept, "{name}: {ended}");
        if name == "no-last-flush" {
            let said = std::fs::read_to_string(&said).unwrap();
            assert!(said.contains("ROWS LOST: 40 rows"), "{said}");
        }
        let _ = std::fs::remove_file(&dir);
    }
}
