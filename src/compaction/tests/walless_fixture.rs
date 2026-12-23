use super::*;

/// A fresh, empty directory for one test's shard.
pub(super) fn temp_shard_dir(label: &str) -> PathBuf {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("psearch-{label}-{}-{nonce}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The width of the fixture descriptor's vector field (`vector_dims = 16`),
/// which every vector the fixture writes must have.
pub(super) const BINDING_DIM: usize = 16;

/// A fresh shard directory whose catalog carries the vector binding; returns
/// the index path inside it.
pub(super) fn bound_walless_catalog(label: &str) -> PathBuf {
    let index_path = temp_shard_dir(&format!("walless-{label}")).join("shard.tv");
    let plan = crate::mapping::derive_plan(
        include_bytes!("../../../tests/fixtures/vector-binding/descriptor.bin"),
        "vector_binding.Named",
    )
    .unwrap();
    assert_eq!(
        plan.dim as usize, BINDING_DIM,
        "the fixture descriptor's vector width"
    );
    let binding = crate::postings::StoredBinding {
        plan_fingerprint: plan.fingerprint,
        body_path: "body".into(),
        vector_binding: crate::mapped_vector::bind(
            &plan.vector_binding.unwrap(),
            Some(&crate::pb::VectorEmbedding::dot_product(
                "test-model",
                plan.dim,
            )),
        )
        .unwrap()
        .encode_to_vec(),
        ..Default::default()
    };
    SegmentCatalog::open(crate::node::segments_root(&index_path))
        .unwrap()
        .publish_binding(&binding)
        .unwrap();
    index_path
}

/// The node the fixture serves its catalog with, opened from disk.
pub(super) fn open_walless(index_path: &Path) -> NodeServiceImpl {
    NodeServiceImpl::open(
        NodeConfig {
            index_path: Some(index_path.to_path_buf()),
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            wal: false,
            integer_fields: vec!["num".into()],
            ..Default::default()
        },
        None,
    )
    .unwrap()
}

/// Bound, WAL-less, segmented catalog served in-process (the shape produced for
/// re-placement split children).
pub(super) fn walless_fixture(label: &str, rows: usize) -> (PathBuf, NodeServiceImpl) {
    let index_path = bound_walless_catalog(label);
    let node = open_walless(&index_path);
    // The vectors are the width the catalog's binding declares.
    let dim = BINDING_DIM;
    let sample = crate::harness::unit_vectors(rows.max(64), dim, 7);
    let config =
        VectorIndex::fit_backend_config(EMBEDDED_TURBOVEC, dim, 4, &sample[..64 * dim]).unwrap();
    {
        let mut guard = crate::node::write_shard(&node.state);
        let index = VectorIndex::from_backend_config(dim, &config).unwrap();
        guard.index = Some(NodeServiceImpl::adopt_layout(guard.bm25.as_ref(), index).unwrap());
    }
    let spec = body_spec();
    for i in 0..rows {
        let text = format!("row{i} common {}", ["red", "green", "blue"][i % 3]);
        let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
        let mut guard = crate::node::write_shard(&node.state);
        node.apply_document_locked(
            &mut guard,
            crate::node::MaterializedDocument {
                doc: AddDocumentsRequest {
                    text,
                    analysis: Some(spec.clone()),
                    integers: vec![crate::pb::IntegerValue {
                        field: "num".into(),
                        value: (i / 3) as i64,
                    }],
                    position_fields: Vec::new(),
                    ..Default::default()
                },
                analyzed,
                vector: Some(sample[i * dim..(i + 1) * dim].to_vec()),
                stable_routing_key: None,
            },
            &mut 0,
            &mut 0,
        )
        .unwrap();
    }
    node.flush_index().unwrap();
    (index_path, node)
}

/// The texts the shard serves, in label order.
pub(super) fn served_texts(node: &NodeServiceImpl) -> Vec<String> {
    let guard = crate::node::read_shard(&node.state);
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        panic!("a segmented fixture")
    };
    let rows = crate::node::physical_rows(&guard);
    (0..rows)
        .filter(|&row| !guard.live_docs.is_deleted(row as usize))
        .map(|row| {
            shard
                .text(row as u32)
                .unwrap_or_else(|| panic!("row {row} has no text"))
        })
        .collect()
}

/// Run the partitioned from-segments compaction on a blocking thread.
pub(super) async fn compact_by_num(node: &NodeServiceImpl) -> Result<CompactShardResponse, Status> {
    let worker = node.clone();
    tokio::task::spawn_blocking(move || {
        worker.compact_shard(&CompactShardRequest {
            partition_column: "num".into(),
            tail_bound: 16,
            ..Default::default()
        })
    })
    .await
    .unwrap()
}

/// Every file under the catalog root, by relative path.
pub(super) fn segment_tree_bytes(index_path: &Path) -> BTreeMap<String, Vec<u8>> {
    let root = crate::node::segments_root(index_path);
    let mut out = BTreeMap::new();
    let mut stack = vec![root.clone()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                stack.push(entry.path());
            } else {
                let relative = entry
                    .path()
                    .strip_prefix(&root)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned();
                out.insert(relative, std::fs::read(entry.path()).unwrap());
            }
        }
    }
    out
}

/// The catalog's `cmp-*` directories the manifest does not publish.
pub(super) fn unpublished_outputs(index_path: &Path) -> Vec<String> {
    let root = crate::node::segments_root(index_path);
    let manifest = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    let mut left: Vec<String> = std::fs::read_dir(root.join("segments"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with("cmp-"))
        .filter(|name| manifest.segments.iter().all(|s| &s.segment_id != name))
        .collect();
    left.sort();
    left
}
