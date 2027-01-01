//! A node serves only the vector backend its settings name. A setup call,
//! a snapshot copy or a shard on disk that names another is refused by
//! name, before anything is written, with the flag that would serve it.

use super::*;
use crate::pb::VectorBackendConfig as WireVectorBackendConfig;

const DIM: usize = 8;

fn scratch(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("foreign-backend-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn config(path: &Path, backend: &str) -> NodeConfig {
    NodeConfig {
        index_path: Some(path.to_path_buf()),
        vector_backend: backend.to_string(),
        vector_embedding: crate::harness::test_embedding(DIM),
        ..Default::default()
    }
}

fn graph_request() -> ConfigureVectorBackendRequest {
    let config = crate::hnsw::HnswConfig::default().backend_config().unwrap();
    ConfigureVectorBackendRequest {
        dim: DIM as u32,
        config: Some(WireVectorBackendConfig {
            backend_kind: config.backend_kind,
            config_format: config.config_format,
            payload: config.payload,
        }),
    }
}

fn turbovec_request() -> ConfigureVectorBackendRequest {
    crate::harness::embedded_backend_request(DIM, 4, &[0.0; DIM], &[1.0; DIM])
}

/// A flushed graph shard at `path` holding `rows` vectors.
fn graph_shard(path: &Path, rows: usize) {
    let node = NodeServiceImpl::open(config(path, crate::hnsw::HNSW), None).unwrap();
    node.apply_backend_config(graph_request()).unwrap();
    for row in 0..rows {
        let mut vector = vec![0.0; DIM];
        vector[row % DIM] = 1.0;
        node.apply_batch(
            AddVectorsRequest::vectors_only(vector, DIM as u32, crate::harness::TEST_MODEL),
            None,
        )
        .unwrap();
    }
    node.flush_index().unwrap();
}

#[test]
fn a_setup_naming_another_backend_is_refused_before_anything_is_written() {
    let root = scratch("setup");
    for (runs, request, other) in [
        (EMBEDDED_TURBOVEC, graph_request(), crate::hnsw::HNSW),
        (crate::hnsw::HNSW, turbovec_request(), EMBEDDED_TURBOVEC),
    ] {
        let path = root.join(format!("{runs}.tv"));
        let node = NodeServiceImpl::open(config(&path, runs), None).unwrap();
        let refused = node.apply_backend_config(request).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(
            refused
                .message()
                .contains(&format!("--vector-backend={other}")),
            "{}",
            refused.message()
        );
        assert!(read_shard(&node.state).index.is_none());
        node.flush_index().unwrap();
        assert!(!path.exists(), "a refused setup left {}", path.display());
        drop(node);
        // The node still takes its own backend afterwards.
        let node = NodeServiceImpl::open(config(&path, runs), None).unwrap();
        let own = if runs == crate::hnsw::HNSW {
            graph_request()
        } else {
            turbovec_request()
        };
        assert!(!node.apply_backend_config(own).unwrap());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_snapshot_of_another_backend_is_refused_and_installs_nothing() {
    let root = scratch("snapshot");
    let source_path = root.join("source.tv");
    graph_shard(&source_path, 3);
    let source = NodeServiceImpl::open(config(&source_path, crate::hnsw::HNSW), None).unwrap();
    source.flush_index().unwrap();
    let directory = root.join("repository");
    std::fs::create_dir_all(&directory).unwrap();
    let (manifest, _) = source
        .export_if_flushed(&source_path, &directory)
        .unwrap()
        .unwrap();
    let target_path = root.join("target.tv");
    let target = NodeServiceImpl::open(config(&target_path, EMBEDDED_TURBOVEC), None).unwrap();
    let refused = target
        .install_staged_repository(&directory, &manifest)
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(
        refused.message().contains("--vector-backend=hnsw"),
        "{}",
        refused.message()
    );
    assert!(read_shard(&target.state).index.is_none());
    assert!(!segments_root(&target_path).join("segments.json").exists());
    assert!(!target_path.exists());
    // A node that runs the graph takes the same snapshot.
    let graph_path = root.join("graph-target.tv");
    let graph = NodeServiceImpl::open(config(&graph_path, crate::hnsw::HNSW), None).unwrap();
    graph
        .install_staged_repository(&directory, &manifest)
        .unwrap();
    assert_eq!(read_shard(&graph.state).index.as_ref().unwrap().len(), 3);
    std::fs::remove_dir_all(root).unwrap();
}

/// A shard set up the old way (the graph sent over the wire to a node
/// started without naming it) stops the start with the flag to pass,
/// whether it holds only its empty image or sealed rows too.
#[test]
fn a_start_over_another_backends_shard_names_the_flag() {
    let root = scratch("start");
    for rows in [0, 3] {
        let path = root.join(format!("rows-{rows}.tv"));
        graph_shard(&path, rows);
        let refused = NodeServiceImpl::open(config(&path, EMBEDDED_TURBOVEC), None)
            .map(|_| ())
            .unwrap_err();
        assert!(
            refused.contains("--vector-backend=hnsw"),
            "{rows} rows: {refused}"
        );
        let served = NodeServiceImpl::open(config(&path, crate::hnsw::HNSW), None).unwrap();
        let len = read_shard(&served.state)
            .index
            .as_ref()
            .map_or(0, VectorIndex::len);
        assert_eq!(len, rows);
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A backend name this build does not serve stops the start, whether or
/// not the shard has files yet: the court tools say `turbovec`, the node
/// knows that backend only as `embedded-turbovec`.
#[test]
fn a_start_naming_an_unknown_backend_is_refused() {
    let root = scratch("unknown");
    let fresh = root.join("fresh.tv");
    let used = root.join("used.tv");
    graph_shard(&used, 3);
    for path in [&fresh, &used] {
        let refused = NodeServiceImpl::open(config(path, "turbovec"), None)
            .map(|_| ())
            .unwrap_err();
        assert!(
            refused.contains("unknown vector backend \"turbovec\"")
                && refused.contains(EMBEDDED_TURBOVEC),
            "{refused}"
        );
    }
    assert!(!fresh.exists());
    std::fs::remove_dir_all(root).unwrap();
}
