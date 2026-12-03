use super::walless_fixture::{
    bound_walless_catalog, compact_by_num, open_walless, segment_tree_bytes, served_texts,
    walless_fixture,
};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn walless_compaction_catches_up_writes_and_deletes_made_after_the_build() {
    let (index_path, node) = walless_fixture("tail", 120);
    // A tombstone the build must reclaim.
    {
        let mut guard = crate::node::write_shard(&node.state);
        node.delete_documents_locked(&mut guard, &[3], None)
            .unwrap();
    }
    // After the outputs are staged and before the tail catch-up, one
    // more row lands in the tail and one sealed row is deleted. The
    // cutover must carry the row and the tombstone.
    segment_staging_hook::install(index_path.clone(), |node| {
        let spec = body_spec();
        let text = "late arrival common".to_string();
        let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
        let mut guard = crate::node::write_shard(&node.state);
        node.apply_document_locked(
            &mut guard,
            crate::node::MaterializedDocument {
                doc: AddDocumentsRequest {
                    text,
                    analysis: Some(spec),
                    integers: vec![crate::pb::IntegerValue {
                        field: "num".into(),
                        value: 10_000,
                    }],
                    ..Default::default()
                },
                analyzed,
                vector: Some(crate::harness::unit_vectors(1, 64, 99)),
                stable_routing_key: None,
            },
            &mut 0,
            &mut 0,
        )
        .map_err(|status| status.message().to_string())?;
        let deleted = node
            .delete_documents_locked(&mut guard, &[5], None)
            .map_err(|status| status.message().to_string())?;
        assert_eq!(deleted.deleted, 1);
        Ok(())
    });
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!(response.rows_before, 120);
    assert_eq!(response.tombstones_reclaimed, 1);
    assert_eq!(
        response.tail_records_applied, 1,
        "the late row was caught up"
    );
    // The dense partitions plus the caught-up row; the tombstone the
    // hook wrote is a physical row the overlay marks.
    assert_eq!(response.rows_after, 120);
    let texts = served_texts(&node);
    assert_eq!(texts.len(), 119);
    assert_eq!(
        texts.iter().filter(|t| *t == "late arrival common").count(),
        1,
        "the late row appears exactly once"
    );
    for gone in ["row3 common red", "row5 common blue"] {
        assert!(!texts.iter().any(|t| t == gone), "{gone} is tombstoned");
    }
    assert_eq!(texts.iter().filter(|t| *t == "row0 common red").count(), 1);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupted_walless_build_leaves_the_serving_catalog_untouched() {
    let (index_path, node) = walless_fixture("interrupted", 120);
    let manifest_before = std::fs::read(SegmentCatalog::manifest_path(
        &crate::node::segments_root(&index_path),
    ))
    .unwrap();
    segment_staging_hook::install(index_path.clone(), |_| Err("injected kill".to_string()));
    let status = compact_by_num(&node).await.unwrap_err();
    assert!(status.message().contains("injected kill"), "{status}");
    // The serving catalog is untouched, and no staged output survived.
    assert_eq!(served_texts(&node).len(), 120);
    assert_eq!(
        std::fs::read(SegmentCatalog::manifest_path(&crate::node::segments_root(
            &index_path
        )))
        .unwrap(),
        manifest_before
    );
    let segments_dir = crate::node::segments_root(&index_path).join("segments");
    assert!(
        !std::fs::read_dir(&segments_dir).unwrap().any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("cmp-")),
        "the failed build's staging was removed"
    );
    assert!(!default_work_dir(&index_path).exists());
    // A retry succeeds with no manual step, serves the same rows, and
    // writes byte-identical outputs to an uninterrupted run's.
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!(response.rows_before, 120);
    assert_eq!(response.rows_after, 120);
    assert_eq!(served_texts(&node).len(), 120);
    let (clean_path, clean_node) = walless_fixture("uninterrupted", 120);
    let clean_response = compact_by_num(&clean_node).await.unwrap();
    assert_eq!(clean_response.rows_after, 120);
    assert_eq!(
        segment_tree_bytes(&index_path),
        segment_tree_bytes(&clean_path)
    );
    drop(node);
    drop(clean_node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    std::fs::remove_dir_all(clean_path.parent().unwrap()).unwrap();
}

/// The catalog's `cmp-*` directories the manifest does not publish.
fn unpublished_outputs(index_path: &Path) -> Vec<String> {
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

/// Install a hook at `point` that appends a document without its vector.
fn hold_a_half_written_row_at(point: segment_staging_hook::Point, index_path: &Path) {
    segment_staging_hook::install_at(point, index_path.to_path_buf(), |node| {
        let spec = body_spec();
        let text = "late arrival common".to_string();
        let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
        let mut guard = crate::node::write_shard(&node.state);
        let doc = AddDocumentsRequest {
            text,
            analysis: Some(spec),
            ..Default::default()
        };
        let document = crate::node::MaterializedDocument {
            doc,
            analyzed,
            vector: None,
            stable_routing_key: None,
        };
        node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
            .map(|_| ())
            .map_err(|status| status.message().to_string())
    });
}

/// A document whose vector has not landed when a seal after staging looks
/// at the tail: the run refuses naming the counts and takes its staged
/// outputs and its work directory with it, and the same request runs once
/// the vector has landed.
async fn a_half_written_row_at(point: segment_staging_hook::Point, name: &str) {
    let (index_path, node) = walless_fixture(name, 120);
    hold_a_half_written_row_at(point, &index_path);
    let status = compact_by_num(&node).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(
        status
            .message()
            .contains("the tail has 1 documents and 0 vectors"),
        "{status}"
    );
    assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
    assert!(!default_work_dir(&index_path).exists());
    assert_eq!(served_texts(&node).len(), 121);

    let vector = crate::pb::AddVectorsRequest {
        vectors: crate::harness::unit_vectors(1, 64, 99),
        dim: 64,
        materialized_rows: Vec::new(),
    };
    node.apply_batch_locked(&mut crate::node::write_shard(&node.state), vector, None)
        .unwrap();
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!((response.rows_before, response.rows_after), (121, 121));
    let texts = served_texts(&node);
    assert_eq!(
        texts.iter().filter(|t| *t == "late arrival common").count(),
        1
    );
    assert_eq!(texts.len(), 121);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_half_written_row_at_the_catch_up_refuses_and_leaves_nothing_staged() {
    a_half_written_row_at(segment_staging_hook::Point::Staged, "half-row-catch-up").await;
}

/// The cutover holds the mutation gate, so only a write that bypasses it
/// (the hook writes under the shard lock alone) can land between its check
/// for documents awaiting vectors and its tail seal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_half_written_row_at_the_cutover_seal_refuses_and_leaves_nothing_staged() {
    a_half_written_row_at(segment_staging_hook::Point::CutoverSeal, "half-row-cutover").await;
}

/// Leave the live catalog's publication uncertain, as a manifest whose
/// rename landed and whose directory sync failed leaves it.
fn leave_the_live_publication_uncertain(node: &NodeServiceImpl) -> Result<(), String> {
    let guard = crate::node::read_shard(&node.state);
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        return Err("a segmented fixture".into());
    };
    crate::segments::FAIL_SET_SYNC.with(|fail| fail.set(true));
    match shard.catalog().commit_current(shard.snapshot().epoch() + 1) {
        Ok(_) => Err("the injected manifest sync failure did not fire".into()),
        Err(_) => Ok(()),
    }
}

/// An install the cutover fence refuses before the commit marker (here an
/// uncertain catalog publication) published nothing and leaves no rollback
/// to run, so the run takes its staged outputs and its work directory with
/// it. The retry after the reopen that settles the publication needs no
/// step by hand.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_install_refused_before_its_marker_leaves_nothing_staged() {
    let (index_path, node) = walless_fixture("install-before-marker", 120);
    segment_staging_hook::install_at(
        segment_staging_hook::Point::CutoverSeal,
        index_path.clone(),
        leave_the_live_publication_uncertain,
    );
    let status = compact_by_num(&node).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Aborted, "{status}");
    assert!(
        status
            .message()
            .contains("uncertain catalog publication cannot enter compaction cutover"),
        "{status}"
    );
    assert!(!marker_path(&index_path).exists());
    assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
    assert!(!default_work_dir(&index_path).exists());
    assert_eq!(served_texts(&node).len(), 120);

    drop(node);
    let node = open_walless(&index_path);
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!((response.rows_before, response.rows_after), (120, 120));
    assert_eq!(served_texts(&node).len(), 120);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// The other side of the marker: a publication that fails once the marker
/// is written rolls back at once (the manifest the cutover kept, the staged
/// outputs removed, the marker removed), and the work directory stays for
/// inspection, refused by name until it is removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_failed_after_the_marker_rolls_back_and_keeps_the_work_dir() {
    let (index_path, node) = walless_fixture("publish-after-marker", 120);
    let manifest = SegmentCatalog::manifest_path(&crate::node::segments_root(&index_path));
    let before = std::fs::read(&manifest).unwrap();
    // The next manifest the compaction thread writes is the cutover's own
    // publication: the backup and the marker are other files.
    segment_staging_hook::install_at(
        segment_staging_hook::Point::CutoverSeal,
        index_path.clone(),
        |_| {
            crate::segments::FAIL_SET_SYNC.with(|fail| fail.set(true));
            Ok(())
        },
    );
    let status = compact_by_num(&node).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert!(
        status.message().contains("publish the compacted set"),
        "{status}"
    );
    assert!(!marker_path(&index_path).exists());
    assert_eq!(std::fs::read(&manifest).unwrap(), before);
    assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
    assert!(default_work_dir(&index_path).exists());
    assert_eq!(served_texts(&node).len(), 120);

    let status = compact_by_num(&node).await.unwrap_err();
    assert!(
        status.message().contains("a previous compaction left it"),
        "{status}"
    );
    std::fs::remove_dir_all(default_work_dir(&index_path)).unwrap();
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!((response.rows_before, response.rows_after), (120, 120));
    assert_eq!(served_texts(&node).len(), 120);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

fn derived_declaration(name: &str) -> Arc<crate::derived::Declaration> {
    use crate::pb::{DerivedColumn, DerivedColumns, DerivedDisclosure, MaterializeKind};
    Arc::new(
        crate::derived::Declaration::compile(&DerivedColumns {
            columns: vec![DerivedColumn {
                name: name.into(),
                expression: "num + 1".into(),
                kind: MaterializeKind::I64 as i32,
                disclosure: DerivedDisclosure::Inputs as i32,
            }],
        })
        .unwrap(),
    )
}

/// Thirty document-only rows numbered by their integer column.
fn append_numbered_rows(node: &NodeServiceImpl) {
    let spec = body_spec();
    for i in 0..30 {
        let text = format!("row{i} common");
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
                        value: i as i64,
                    }],
                    ..Default::default()
                },
                analyzed,
                vector: None,
                stable_routing_key: None,
            },
            &mut 0,
            &mut 0,
        )
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn walless_compaction_under_a_changed_declaration_refuses_naming_both() {
    let declaration = derived_declaration;
    let index_path = bound_walless_catalog("derived");
    let mut node = NodeServiceImpl::open(
        NodeConfig {
            index_path: Some(index_path.clone()),
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            wal: false,
            integer_fields: vec!["num".into()],
            derived: Some(declaration("num_d")),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    append_numbered_rows(&node);
    node.flush_index().unwrap();
    // The node now declares a changed declaration; the catalog's rows
    // carry the old one's values. The refusal names both.
    node.config.derived = Some(declaration("num_e"));
    let status = node
        .compact_shard(&CompactShardRequest {
            partition_column: "num".into(),
            tail_bound: 16,
            ..Default::default()
        })
        .unwrap_err();
    let message = status.message();
    assert!(
        message.contains("was written under derived-column declaration"),
        "{message}"
    );
    assert!(
        message.contains(&declaration("num_d").fingerprint().to_string()),
        "{message}"
    );
    assert!(
        message.contains(&declaration("num_e").fingerprint().to_string()),
        "{message}"
    );
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}
