use super::*;
use crate::pb::node_service_server::NodeService;
use crate::segments::{SegmentCatalog, SegmentSource};

fn fixture(label: &str) -> (PathBuf, NodeConfig, Arc<OpenedSegmentSet>) {
    let root =
        std::env::temp_dir().join(format!("node-publication-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("index");
    let bm25_path = root.join("documents.bm25");
    let live_path = root.join("live.bin");
    let mut store = crate::postings::Bm25Store::with_text_fields(&["body"]);
    for row in 0..2 {
        store.add_document(
            row,
            "document".into(),
            crate::analyzer::analyze_document_native(
                "document",
                Some(&crate::analyzer::body_spec()),
            )
            .unwrap(),
        );
    }
    store.save(&bm25_path).unwrap();
    LiveDocs::default().write(&live_path, 2).unwrap();
    let catalog = SegmentCatalog::open(segments_root(&path)).unwrap();
    let old = catalog
        .append(SegmentSource {
            multi_res_path: None,
            segment_id: "old",
            generation: 1,
            base_label: 0,
            backend_kind: "",
            vector_path: None,
            exact_vector_path: None,
            bm25_path: &bm25_path,
            live_docs_path: &live_path,
            partition_column: None,
            parents_colocated: false,
        })
        .unwrap();
    let config = NodeConfig {
        index_path: Some(path),
        wal: false,
        ..Default::default()
    };
    (root, config, old)
}

fn claim(node: &NodeServiceImpl) -> StatsClaim {
    let guard = read_shard(&node.state);
    StatsClaim::required(guard.stats_epoch, &guard.stats_incarnation.bytes().unwrap()).unwrap()
}

#[test]
fn uncertain_manifest_keeps_old_runtime_and_blocks_flush_until_reopen() {
    let (root, config, old) = fixture("uncertain");
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let claim = {
        let guard = read_shard(&node.state);
        StatsClaim::required(guard.stats_epoch, &guard.stats_incarnation.bytes().unwrap()).unwrap()
    };
    node.flush_index().unwrap();
    assert!(read_shard(&node.state).files_current);
    crate::segments::FAIL_SET_SYNC.with(|fail| fail.set(true));
    let error = node
        .publish_segment_rows_blocking(
            claim,
            old.epoch(),
            &[SegmentRowRetirement {
                segment_id: "old".into(),
                rows: vec![0],
            }],
            vec![],
        )
        .unwrap_err();
    assert!(error.message().contains("after manifest rename"), "{error}");
    let held = runtime
        .block_on(node.health(Request::new(crate::pb::HealthRequest {})))
        .unwrap()
        .into_inner();
    assert_eq!(read_shard(&node.state).stats_epoch, claim.epoch);
    assert_eq!(held.deleted_docs, 0);
    assert!(node.ingest_fence().is_some());
    // Model an export whose initial flush preceded the uncertain commit.
    let export = root.join("export");
    std::fs::create_dir(&export).unwrap();
    let copy_error = node
        .export_if_flushed(config.index_path.as_ref().unwrap(), &export)
        .expect_err("an already-flushed snapshot must reject uncertain publication");
    assert!(copy_error.message().contains("uncertain"));
    assert_eq!(std::fs::read_dir(&export).unwrap().count(), 0);
    assert!(node
        .flush_index()
        .unwrap_err()
        .message()
        .contains("uncertain"));
    assert_eq!(old.live_docs(0).deleted_count(), 0);
    drop(node);
    let recovered = NodeServiceImpl::open(config, None).unwrap();
    let recovered_health = runtime
        .block_on(recovered.health(Request::new(crate::pb::HealthRequest {})))
        .unwrap()
        .into_inner();
    assert_eq!(recovered_health.deleted_docs, 1);
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn publication_refuses_stale_owners_and_unsealed_rows_without_changing_disk() {
    let (root, config, old) = fixture("preconditions");
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    let expected = claim(&node);
    let manifest_path = segments_root(config.index_path.as_ref().unwrap()).join("segments.json");
    let before = std::fs::read(&manifest_path).unwrap();
    let retirement = [SegmentRowRetirement {
        segment_id: "old".into(),
        rows: vec![0],
    }];
    for (version, epoch) in [
        (StatsClaim::default(), old.epoch()),
        (
            StatsClaim::required(expected.epoch, &[1; 32]).unwrap(),
            old.epoch(),
        ),
        (expected, old.epoch() + 1),
    ] {
        assert!(node
            .publish_segment_rows_blocking(version, epoch, &retirement, vec![])
            .is_err());
        assert_eq!(std::fs::read(&manifest_path).unwrap(), before);
    }
    {
        let mut guard = write_shard(&node.state);
        let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_mut() else {
            panic!("segmented fixture")
        };
        shard
            .add_document(
                2,
                "pending".into(),
                crate::analyzer::analyze_document_native(
                    "pending",
                    Some(&crate::analyzer::body_spec()),
                )
                .unwrap(),
                None,
            )
            .unwrap();
    }
    let error = node
        .publish_segment_rows_blocking(expected, old.epoch(), &retirement, vec![])
        .unwrap_err();
    assert!(error.message().contains("sealed document tail"), "{error}");
    assert_eq!(std::fs::read(&manifest_path).unwrap(), before);
    assert_eq!(
        read_shard(&node.state).bm25.as_ref().unwrap().doc_count(),
        3
    );
    assert!(node.ingest_fence().is_none());
    drop(node);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn publication_cannot_bypass_wal_recovery() {
    let (root, mut config, old) = fixture("wal");
    config.wal = true;
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    let manifest_path = segments_root(config.index_path.as_ref().unwrap()).join("segments.json");
    let before = std::fs::read(&manifest_path).unwrap();
    let error = node
        .publish_segment_rows_blocking(
            claim(&node),
            old.epoch(),
            &[SegmentRowRetirement {
                segment_id: "old".into(),
                rows: vec![0],
            }],
            vec![],
        )
        .unwrap_err();
    assert!(error.message().contains("without WAL"), "{error}");
    assert_eq!(std::fs::read(&manifest_path).unwrap(), before);
    assert!(node.ingest_fence().is_none());
    // Retiring a failed writer does not change the configured recovery
    // contract. It must not turn this into an unlogged publication target.
    write_shard(&node.state).wal = None;
    let error = node
        .publish_segment_rows_blocking(
            claim(&node),
            old.epoch(),
            &[SegmentRowRetirement {
                segment_id: "old".into(),
                rows: vec![0],
            }],
            vec![],
        )
        .unwrap_err();
    assert!(error.message().contains("without WAL"), "{error}");
    assert_eq!(std::fs::read(&manifest_path).unwrap(), before);
    drop(node);
    std::fs::remove_dir_all(root).unwrap();
}

/// A publication leaves every row it doesn't retire live and under its id,
/// so the shard names the rows that went since an earlier answer, by the id
/// a hit carries, and one that only adds rows leaves the version as it was.
#[test]
fn a_publication_names_the_rows_it_retired() {
    let (root, mut config, old) = fixture("rows-version");
    config.slot_offset = 100;
    let node = NodeServiceImpl::open(config, None).unwrap();
    let read = |since: &[u8]| read_shard(&node.state).rows_read(since).unwrap();
    let gone = |since: &[u8]| read(since).retired.map(|rows| rows.vector_ids);
    let before = read(&[]).version;
    assert_eq!(gone(&before), Some(vec![]), "nothing changed yet");

    let (documents, live) = (root.join("documents.bm25"), root.join("live.bin"));
    let added = |id: &'static str, base_label| SegmentSource {
        multi_res_path: None,
        segment_id: id,
        generation: 1,
        base_label,
        backend_kind: "",
        vector_path: None,
        exact_vector_path: None,
        bm25_path: &documents,
        live_docs_path: &live,
        partition_column: None,
        parents_colocated: false,
    };
    node.publish_segment_rows_blocking(claim(&node), old.epoch(), &[], vec![added("new", 2)])
        .unwrap();
    assert_eq!(read(&[]).version, before, "rows were only added");

    let retire = |segment: &str, rows| SegmentRowRetirement {
        segment_id: segment.into(),
        rows,
    };
    let retired = [retire("new", vec![1]), retire("old", vec![0])];
    node.publish_segment_rows_blocking(claim(&node), old.epoch() + 1, &retired, vec![])
        .unwrap();
    let after = read(&before);
    assert_ne!(after.version, before);
    assert_eq!(gone(&before), Some(vec![100, 103]));
    assert_eq!(gone(&after.version), Some(vec![]));
    drop(node);
    std::fs::remove_dir_all(root).unwrap();
}

/// A publication leaves every row it does not retire live and under its id,
/// so an earlier version is still read whole after it. One that only adds
/// rows leaves the rows' version as it was.
#[test]
fn an_earlier_version_is_read_whole_after_a_publication() {
    let (root, mut config, old) = fixture("rows-read-whole");
    config.slot_offset = 100;
    let node = NodeServiceImpl::open(config, None).unwrap();
    let version = || read_shard(&node.state).rows_read(&[]).unwrap().version;
    let (before, named) = (version(), read_shard(&node.state).rows_as_of().unwrap());
    let read = || {
        let rows = read_shard(&node.state).rows_for(Some(&named), 0, &[], 100);
        rows.map(|rows| (rows.deleted, rows.end))
    };
    assert_eq!(read().unwrap(), (None, None), "nothing changed yet");

    let (documents, live) = (root.join("documents.bm25"), root.join("live.bin"));
    let added = SegmentSource {
        multi_res_path: None,
        segment_id: "new",
        generation: 1,
        base_label: 2,
        backend_kind: "",
        vector_path: None,
        exact_vector_path: None,
        bm25_path: &documents,
        live_docs_path: &live,
        partition_column: None,
        parents_colocated: false,
    };
    node.publish_segment_rows_blocking(claim(&node), old.epoch(), &[], vec![added])
        .unwrap();
    assert_eq!(version(), before, "rows were only added");
    assert_eq!(read().unwrap(), (None, Some(2)));

    let retire = |segment: &str, rows| SegmentRowRetirement {
        segment_id: segment.into(),
        rows,
    };
    let retired = [retire("new", vec![1]), retire("old", vec![0])];
    node.publish_segment_rows_blocking(claim(&node), old.epoch() + 1, &retired, vec![])
        .unwrap();
    assert_ne!(version(), before);
    assert_eq!(read().unwrap(), (None, Some(2)));
    let now = read_shard(&node.state).rows_as_of().unwrap();
    let now = read_shard(&node.state).rows_for(Some(&now), 0, &[], 100);
    assert_eq!(now.unwrap().deleted.unwrap()[..], [0b1001]);
    drop(node);
    std::fs::remove_dir_all(root).unwrap();
}

/// A maintenance rewrite numbers rows anew: nothing read before it holds.
#[test]
fn a_rewrite_accounts_for_no_earlier_row() {
    let (root, config, old) = fixture("rows-renumbered");
    let node = NodeServiceImpl::open(config, None).unwrap();
    let before = read_shard(&node.state).rows_read(&[]).unwrap().version;
    let (catalog, set, live, backend, _, next) = node
        .snapshot_for_publication(claim(&node), old.epoch(), false)
        .unwrap();
    let prepared = node
        .prepare_serving_state(&catalog, &set, live, backend)
        .unwrap();
    install_prepared_serving_state(&mut write_shard(&node.state), prepared, next.epoch, None);
    let after = read_shard(&node.state).rows_read(&before).unwrap();
    assert_ne!(after.version, before);
    assert!(after.retired.is_none());
    drop(node);
    std::fs::remove_dir_all(root).unwrap();
}

/// A maintenance rewrite numbers rows anew: nothing read before it holds.
#[test]
fn a_rewrite_ends_every_earlier_version() {
    let (root, config, old) = fixture("rows-rewritten");
    let node = NodeServiceImpl::open(config, None).unwrap();
    let before = read_shard(&node.state).rows_as_of().unwrap();
    let (catalog, set, live, backend, _, next) = node
        .snapshot_for_publication(claim(&node), old.epoch(), false)
        .unwrap();
    let prepared = node
        .prepare_serving_state(&catalog, &set, live, backend)
        .unwrap();
    install_prepared_serving_state(&mut write_shard(&node.state), prepared, next.epoch, None);
    let read = read_shard(&node.state).rows_for(Some(&before), 0, &[], 0);
    let ended = read.map(|_| ()).unwrap_err();
    assert!(
        crate::stats_identity::is_stale_stats_epoch(&ended),
        "{ended}"
    );
    drop(node);
    std::fs::remove_dir_all(root).unwrap();
}

/// It asks for the fence at its start and can wait for the shard after that.
#[test]
fn a_publication_that_waited_for_the_shard_does_not_get_into_a_copy() {
    use crate::compaction::segment_staging_hook::{install_at, Point};
    let (root, config, old) = fixture("copy");
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    let publish = || {
        let first_row = [SegmentRowRetirement {
            segment_id: "old".into(),
            rows: vec![0],
        }];
        node.publish_segment_rows_blocking(claim(&node), old.epoch(), &first_row, vec![])
    };
    install_at(Point::ShardAwaited, config.index_path.unwrap(), |node| {
        node.fence_clients("it moves".to_string());
        Ok(())
    });
    let refused = publish().unwrap_err();
    assert!(refused.message().contains("holds a copy"), "{refused}");
    assert!(!read_shard(&node.state).live_docs.is_deleted(0));
    node.lift_ingest_fence("it moves");
    publish().unwrap();
    assert!(read_shard(&node.state).live_docs.is_deleted(0));
    std::fs::remove_dir_all(root).unwrap();
}

/// A row that an earlier change took out stays out of every version since,
/// also when a later publication names it once more.
#[test]
fn a_row_retired_twice_does_not_come_back() {
    let (root, config, old) = fixture("retired-twice");
    let node = NodeServiceImpl::open(config, None).unwrap();
    let retire = |rows| SegmentRowRetirement {
        segment_id: "old".into(),
        rows,
    };
    node.publish_segment_rows_blocking(claim(&node), old.epoch(), &[retire(vec![0])], vec![])
        .unwrap();
    let named = read_shard(&node.state).rows_as_of().unwrap();
    let again = [retire(vec![0, 1])];
    node.publish_segment_rows_blocking(claim(&node), old.epoch() + 1, &again, vec![])
        .unwrap();
    let read = read_shard(&node.state).rows_for(Some(&named), 0, &[], 0);
    let gone = read.unwrap().deleted.expect("row 0 was gone");
    assert_eq!(gone[..], [0b01]);
    drop(node);
    std::fs::remove_dir_all(root).unwrap();
}

/// The same after a delete by a client, which the catalog does not have yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_deleted_by_a_client_and_retired_does_not_come_back() {
    let (root, config, old) = fixture("deleted-then-retired");
    let node = NodeServiceImpl::open(config, None).unwrap();
    let request = crate::pb::DeleteDocumentsRequest {
        doc_ids: vec![node.config.slot_offset],
        ..Default::default()
    };
    crate::pb::node_service_server::NodeService::delete_documents(
        &node,
        tonic::Request::new(request),
    )
    .await
    .unwrap();
    let named = read_shard(&node.state).rows_as_of().unwrap();
    let gone = || {
        let read = read_shard(&node.state).rows_for(Some(&named), 0, &[], 0);
        read.unwrap().deleted.map(|words| words[0])
    };
    assert_eq!(gone(), Some(1));
    let retire = SegmentRowRetirement {
        segment_id: "old".into(),
        rows: vec![0, 1],
    };
    let done = tokio::task::block_in_place(|| {
        node.publish_segment_rows_blocking(claim(&node), old.epoch(), &[retire], vec![])
    });
    done.unwrap();
    assert_eq!(gone(), Some(1), "the row came back");
    drop(node);
    std::fs::remove_dir_all(root).unwrap();
}
