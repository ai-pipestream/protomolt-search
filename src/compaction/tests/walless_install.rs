//! What a from-segments install leaves when it fails on either side of its
//! commit marker.

use super::walless_fixture::{
    compact_by_num, open_walless, served_texts, unpublished_outputs, walless_fixture,
};
use super::*;

/// Leave the live catalog's publication uncertain, as a manifest whose
/// rename landed and whose directory sync failed leaves it.
fn leave_the_live_publication_uncertain(node: &NodeServiceImpl) -> Result<(), String> {
    let guard = crate::node::read_shard(&node.state);
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        return Err("a segmented fixture".into());
    };
    crate::segments::FAIL_SET_SYNC.with(|fail| fail.set(true));
    match shard.catalog().commit_current(shard.snapshot().epoch() + 1) {
        Err(error) if error.contains("injected directory sync failure") => Ok(()),
        Err(error) => Err(error),
        Ok(_) => Err("the injected manifest sync failure did not fire".into()),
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

/// The files are those of another image from the next start on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_half_installed_image_refuses_the_cutover() {
    let (index_path, node) = walless_fixture("half-installed", 120);
    let manifest = SegmentCatalog::manifest_path(&crate::node::segments_root(&index_path));
    let before = std::fs::read(&manifest).unwrap();
    segment_staging_hook::install_at(
        segment_staging_hook::Point::CutoverSeal,
        index_path.clone(),
        |node| {
            crate::node::write_shard(&node.state).half_installed = Some("no room".into());
            Ok(())
        },
    );
    let refused = compact_by_num(&node).await.unwrap_err();
    assert!(refused.message().contains("half way"), "{refused}");
    assert!(!marker_path(&index_path).exists());
    assert_eq!(std::fs::read(&manifest).unwrap(), before);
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
        status.message().contains("compaction work directory")
            && status.message().contains("is not empty"),
        "{status}"
    );
    std::fs::remove_dir_all(default_work_dir(&index_path)).unwrap();
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!((response.rows_before, response.rows_after), (120, 120));
    assert_eq!(served_texts(&node).len(), 120);
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// Which step of writing the commit marker fails.
#[derive(Clone, Copy)]
enum MarkerFault {
    /// The manifest copy: a directory holds its path.
    ManifestCopy,
    /// The marker's temporary file: a directory holds its path.
    MarkerFile,
    /// The directory sync once the marker is renamed into place.
    MarkerSync,
}

/// Append five rows with their vectors and seal them.
fn seal_five_more_rows(node: &NodeServiceImpl) {
    let spec = body_spec();
    for i in 0..5u64 {
        let text = format!("later row{i} common");
        let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
        let doc = AddDocumentsRequest {
            text,
            analysis: Some(spec.clone()),
            integers: vec![crate::pb::IntegerValue {
                field: "num".into(),
                value: 1_000 + i as i64,
            }],
            ..Default::default()
        };
        let document = crate::node::MaterializedDocument {
            doc,
            analyzed,
            vector: Some(crate::harness::unit_vectors(
                1,
                super::walless_fixture::BINDING_DIM,
                200 + i,
            )),
            stable_routing_key: None,
        };
        let mut guard = crate::node::write_shard(&node.state);
        node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
            .unwrap();
    }
    node.flush_index().unwrap();
}

/// A run whose marker step fails at `fault` leaves no marker and no staged
/// output; only a marker that reached disk rolls back, which keeps the work
/// directory. Seals made after the failed run survive a reopen, which
/// removes a kept sidecar left behind, and the next compaction runs.
async fn a_marker_step_that_fails(fault: MarkerFault, name: &str) {
    let (index_path, node) = walless_fixture(name, 120);
    let blocker = match fault {
        MarkerFault::ManifestCopy => Some(manifest_backup_path(&crate::node::segments_root(
            &index_path,
        ))),
        MarkerFault::MarkerFile => {
            let mut tmp = marker_path(&index_path).into_os_string();
            tmp.push(format!(".tmp-{}", std::process::id()));
            Some(PathBuf::from(tmp))
        }
        MarkerFault::MarkerSync => None,
    };
    if let Some(blocker) = &blocker {
        std::fs::create_dir(blocker).unwrap();
    }
    if let MarkerFault::MarkerSync = fault {
        segment_staging_hook::install_at(
            segment_staging_hook::Point::CutoverSeal,
            index_path.clone(),
            |_| {
                super::super::recovery::FAIL_MARKER_SYNC.with(|fail| fail.set(true));
                Ok(())
            },
        );
    }
    let status = compact_by_num(&node).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert!(!marker_path(&index_path).exists(), "{status}");
    assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
    let rolled_back = matches!(fault, MarkerFault::MarkerSync);
    assert_eq!(default_work_dir(&index_path).exists(), rolled_back);
    assert_eq!(served_texts(&node).len(), 120);
    // A run refused before its marker leaves the sidecar it kept, which
    // nothing reads without a marker; the rollback put it back.
    let kept = live_docs_backup_path(&index_path);
    assert_eq!(kept.exists(), !rolled_back);
    if let Some(blocker) = blocker {
        std::fs::remove_dir(blocker).unwrap();
    }
    if rolled_back {
        std::fs::remove_dir_all(default_work_dir(&index_path)).unwrap();
    }

    seal_five_more_rows(&node);
    assert_eq!(served_texts(&node).len(), 125);
    drop(node);
    let node = open_walless(&index_path);
    assert!(
        !kept.exists(),
        "an open with no marker removes a kept sidecar"
    );
    assert_eq!(served_texts(&node).len(), 125);
    let response = compact_by_num(&node).await.unwrap();
    assert_eq!((response.rows_before, response.rows_after), (125, 125));
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_manifest_copy_that_cannot_be_written_leaves_nothing_staged() {
    a_marker_step_that_fails(MarkerFault::ManifestCopy, "copy-fails").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marker_that_cannot_be_written_leaves_nothing_staged() {
    a_marker_step_that_fails(MarkerFault::MarkerFile, "marker-fails").await;
}

/// The rename landed, so the marker is rolled back at once: left on disk, it
/// would make every Flush and seal refuse until the next open rolled it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marker_whose_sync_fails_rolls_back_before_later_seals() {
    a_marker_step_that_fails(MarkerFault::MarkerSync, "marker-sync-fails").await;
}

/// Plant `plant` at the cutover, after the preflight (which refuses a marker
/// already on disk) and before the install writes its own marker.
fn plant_at_the_cutover(index_path: &Path, plant: impl FnOnce() + Send + 'static) {
    segment_staging_hook::install_at(
        segment_staging_hook::Point::CutoverSeal,
        index_path.to_path_buf(),
        move |_| {
            plant();
            Ok(())
        },
    );
}

/// The next run refuses a marker left on disk as stale, by its path.
async fn assert_refused_as_stale(node: &NodeServiceImpl, index_path: &Path) {
    let status = compact_by_num(node).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    let marker = marker_path(index_path).display().to_string();
    assert!(
        status.message().contains("is stale") && status.message().contains(&marker),
        "{status}"
    );
}

/// A marker that is not this run's (put there from outside the node once the
/// run is past its preflight; defense in depth) is not this run's to roll
/// back: a marker write that fails before its rename leaves
/// that marker, and the published segments it names, as they were, and
/// still takes its own staged outputs and work directory with it. The next
/// run refuses the marker as stale, and so do Flush, seals and publication.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_marker_write_leaves_another_runs_marker_alone() {
    use super::super::recovery::{write_marker, CommitMarker};
    let (index_path, node) = walless_fixture("foreign-marker", 120);
    let root = crate::node::segments_root(&index_path);
    let manifest = SegmentCatalog::read_manifest(&root).unwrap().unwrap();
    let live = manifest.segments[0].segment_id.clone();
    let foreign = CommitMarker {
        format: MARKER_FORMAT,
        old_wal_generation: 0,
        new_wal_generation: 0,
        walless: true,
        work_dir: index_path.with_extension("earlier-compact"),
        staged_segments: vec![live.clone()],
        replaced_segments: Vec::new(),
        live_docs_kept: false,
        manifest_kept: true,
    };
    // The marker as write_marker lays it down, held until the cutover.
    write_marker(&index_path, &foreign).unwrap();
    let foreign_bytes = std::fs::read(marker_path(&index_path)).unwrap();
    std::fs::remove_file(marker_path(&index_path)).unwrap();
    let mut tmp = marker_path(&index_path).into_os_string();
    tmp.push(format!(".tmp-{}", std::process::id()));
    let (marker, bytes) = (marker_path(&index_path), foreign_bytes.clone());
    plant_at_the_cutover(&index_path, move || {
        std::fs::write(&marker, &bytes).unwrap();
        std::fs::create_dir(&tmp).unwrap();
    });

    let status = compact_by_num(&node).await.unwrap_err();
    assert!(
        status.message().contains("write the compaction marker"),
        "{status}"
    );
    assert_eq!(
        std::fs::read(marker_path(&index_path)).unwrap(),
        foreign_bytes
    );
    assert!(SegmentCatalog::segment_dir(&root, &live).exists());
    assert_eq!(
        SegmentCatalog::read_manifest(&root).unwrap().unwrap(),
        manifest
    );
    assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
    assert!(!default_work_dir(&index_path).exists());
    assert_eq!(served_texts(&node).len(), 120);
    refuses_to_flush_past_the_marker(&node).await;
    assert_refused_as_stale(&node, &index_path).await;
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A marker left on disk with nothing pending: the next open rolls back to
/// the catalog its cutover found, so nothing is flushed, sealed or
/// published meanwhile.
pub(super) async fn refuses_to_flush_past_the_marker(node: &NodeServiceImpl) {
    let node = node.clone();
    let refusals = tokio::task::spawn_blocking(move || {
        let (claim, epoch) = super::failed_commit::publication_claim(&node);
        [
            node.flush_index().map(drop),
            node.seal_tail().map(drop),
            node.publish_segment_rows_blocking(claim, epoch, &[], Vec::new())
                .map(drop),
        ]
    })
    .await
    .unwrap();
    for status in refusals {
        let status = status.expect_err("a stranded marker refuses");
        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
        assert!(status.message().contains("no cutover pending"), "{status}");
    }
}

/// A marker that cannot be read back after a failed write may be this run's,
/// so the run neither rolls it back nor cleans up: the staged outputs, the
/// work directory and the manifest stay as they are, the marker write leaves
/// no temporary file, and the next run refuses the marker as stale.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_marker_after_a_failed_write_keeps_everything() {
    let (index_path, node) = walless_fixture("unreadable-marker", 120);
    let manifest = SegmentCatalog::manifest_path(&crate::node::segments_root(&index_path));
    let before = std::fs::read(&manifest).unwrap();
    // A directory at the marker's path once the run is past its preflight:
    // the rename onto it fails, and so does reading it back.
    let marker = marker_path(&index_path);
    plant_at_the_cutover(&index_path, move || std::fs::create_dir(&marker).unwrap());
    let mut tmp = marker_path(&index_path).into_os_string();
    tmp.push(format!(".tmp-{}", std::process::id()));

    let status = compact_by_num(&node).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert!(
        status.message().contains("write the compaction marker"),
        "{status}"
    );
    assert!(!PathBuf::from(tmp).exists());
    assert_ne!(unpublished_outputs(&index_path), Vec::<String>::new());
    assert!(default_work_dir(&index_path).exists());
    assert_eq!(std::fs::read(&manifest).unwrap(), before);
    assert_eq!(served_texts(&node).len(), 120);
    refuses_to_flush_past_the_marker(&node).await;

    assert_refused_as_stale(&node, &index_path).await;
    drop(node);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}
