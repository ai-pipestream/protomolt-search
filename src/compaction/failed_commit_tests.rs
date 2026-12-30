//! On the WAL path, a closing flush that cannot remove the commit marker
//! keeps the cutover pending, WAL reads refuse meanwhile, and a reopen
//! serves every row a Flush acked, a rollback's included.

use super::*;
use crate::compaction::recovery::{CommitFault, FAIL_COMMIT};
use crate::compaction::rollback::INTERRUPT_ROLLBACK;
use crate::compaction::tests::failed_commit::{assert_settled, sorted_texts};

/// Run a compaction whose closing flush cannot remove the marker. Only
/// the closing flush commits on this thread.
pub(super) fn compact_failing_the_removal(fixture: &Fixture) {
    FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::Removal)));
    let status = fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .expect_err("the closing flush fails its commit");
    assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
    assert_eq!(status.code(), tonic::Code::Internal, "{status}");
    assert!(
        status.message().contains("complete compaction cutover"),
        "{status}"
    );
    assert!(marker_path(fixture.config.index_path.as_ref().unwrap()).is_file());
}

fn run_failed_removal() {
    let mut fixture = Fixture::new();
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    compact_failing_the_removal(&fixture);
    let index_path = fixture.config.index_path.clone().unwrap();

    fixture.node.flush_index().unwrap();
    fixture.append(0);
    fixture.node.flush_index().unwrap();
    let texts = sorted_texts(&fixture.node);
    assert_eq!(texts.len(), 3);
    let config = stop(&mut fixture);
    fixture.node = NodeServiceImpl::open(config, None).unwrap();
    assert_eq!(sorted_texts(&fixture.node), texts);
    assert_settled(&index_path);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_marker_removal_loses_no_row_a_later_flush_acked_on_the_wal_path() {
    tokio::task::spawn_blocking(run_failed_removal)
        .await
        .unwrap();
}

/// A WAL read while the commit is pending: the records it would hand out
/// live in the generation the next open would remove.
pub(super) fn read_wal_from(node: &NodeServiceImpl, generation: u64) -> Result<(), Status> {
    use crate::pb::node_service_server::NodeService;
    let log_id = crate::node::read_shard(&node.state)
        .wal
        .as_ref()
        .map_or_else(String::new, |wal| wal.log_id().to_string());
    tokio::runtime::Handle::current()
        .block_on(
            node.read_wal(tonic::Request::new(crate::pb::ReadWalRequest {
                generation,
                after_clock: 0,
                log_id,
            })),
        )
        .map(drop)
}

/// A cutover left pending with a delete that only the live-docs sidecar
/// holds, after a Flush whose commit failed too sealed one more row;
/// returns the texts flushed before the run.
pub(super) fn pending_after_more_seals(fixture: &Fixture) -> Vec<String> {
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    // Deleted after its row sealed, so only the live-docs sidecar holds it.
    fixture
        .node
        .delete_documents_locked(&mut fixture.node.state.write().unwrap(), &[0], None)
        .unwrap();
    fixture.node.flush_index().unwrap();
    let flushed = sorted_texts(&fixture.node);
    assert_eq!(flushed, ["replayed tail"]);
    compact_failing_the_removal(fixture);
    let status = read_wal_from(&fixture.node, 1).expect_err("a pending cutover refuses WAL reads");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(
        status.message().contains("pending its closing flush"),
        "{status}"
    );

    fixture.append(0);
    FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::Removal)));
    fixture
        .node
        .flush_index()
        .expect_err("a Flush retries the pending commit");
    assert_eq!(FAIL_COMMIT.with(std::cell::Cell::take), None);
    flushed
}

/// Stop the fixture's node, as a restart does, and return its config.
pub(super) fn stop(fixture: &mut Fixture) -> NodeConfig {
    drop(std::mem::replace(
        &mut fixture.node,
        NodeServiceImpl::new(None, NodeConfig::default()),
    ));
    fixture.config.clone()
}

/// The reopened shard serves `flushed`, holds nothing a rollback left, and
/// keeps flushing.
pub(super) fn assert_rolled_back(fixture: &mut Fixture, config: NodeConfig, flushed: &[String]) {
    fixture.node = NodeServiceImpl::open(config, None).unwrap();
    let index_path = fixture.config.index_path.clone().unwrap();
    assert_eq!(sorted_texts(&fixture.node), flushed);
    assert_settled(&index_path);
    let rewritten = wal::gen_dir(&wal::wal_dir(&index_path), 1);
    assert!(!rewritten.exists(), "the rewritten generation is removed");
    for _ in 0..3 {
        fixture.append(1);
        fixture.node.flush_index().unwrap();
    }
    assert_settled(&index_path);
    assert_eq!(sorted_texts(&fixture.node).len(), flushed.len() + 3);
}

fn run_restart_while_pending() {
    let mut fixture = Fixture::new();
    let flushed = pending_after_more_seals(&fixture);
    let config = stop(&mut fixture);
    assert_rolled_back(&mut fixture, config, &flushed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_while_the_commit_is_pending_rolls_back_to_the_flushed_rows_on_the_wal_path() {
    tokio::task::spawn_blocking(run_restart_while_pending)
        .await
        .unwrap();
}

fn run_interrupted_rollbacks() {
    let mut steps = 1;
    loop {
        let mut fixture = Fixture::new();
        let flushed = pending_after_more_seals(&fixture);
        let config = stop(&mut fixture);
        let index_path = config.index_path.clone().unwrap();
        INTERRUPT_ROLLBACK.with(|left| left.set(Some(steps)));
        let interrupted = std::panic::catch_unwind(|| {
            crate::compaction::recover_interrupted(&index_path).unwrap();
        })
        .is_err();
        INTERRUPT_ROLLBACK.with(|left| left.set(None));
        // The marker goes in the last step but one; the copy, after it.
        assert_eq!(marker_path(&index_path).is_file(), interrupted && steps < 5);
        let copy = manifest_backup_path(&crate::node::segments_root(&index_path));
        assert_eq!(copy.is_file(), interrupted);
        assert_rolled_back(&mut fixture, config, &flushed);
        if !interrupted {
            // Restoring the manifest, removing unpublished segments,
            // restoring the sidecar, removing the rewritten generation and
            // removing the marker.
            assert_eq!(steps, 6, "a WAL-path rollback has five steps");
            break;
        }
        steps += 1;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rollback_interrupted_after_any_step_runs_again_at_the_next_open_on_the_wal_path() {
    tokio::task::spawn_blocking(run_interrupted_rollbacks)
        .await
        .unwrap();
}

/// A marker whose rename landed and whose sync failed, with nothing
/// pending: a restart serves every row a Flush acked, whether the install
/// rolled the marker back at once or every Flush refused until the reopen.
fn run_marker_sync_failure() {
    let mut fixture = Fixture::new();
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    let flushed = sorted_texts(&fixture.node);
    crate::compaction::recovery::FAIL_MARKER_SYNC.with(|fail| fail.set(true));
    let status = fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .expect_err("the marker's directory sync fails");
    assert!(
        status.message().contains("write the compaction marker"),
        "{status}"
    );
    assert!(fixture
        .node
        .state
        .read()
        .unwrap()
        .pending_compaction
        .is_none());

    fixture.append(0);
    let acked = match fixture.node.flush_index() {
        Ok(_) => sorted_texts(&fixture.node),
        Err(status) => {
            assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
            assert!(status.message().contains("no cutover pending"), "{status}");
            flushed
        }
    };
    let config = stop(&mut fixture);
    assert_rolled_back(&mut fixture, config, &acked);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_after_a_failed_marker_sync_serves_every_row_a_flush_acked() {
    tokio::task::spawn_blocking(run_marker_sync_failure)
        .await
        .unwrap();
}

/// A marker with no manifest copy beside it is a state the cutover never
/// leaves: the open refuses, naming the marker, before it changes anything.
fn run_marker_without_its_copy() {
    use crate::compaction::recovery::{write_marker, CommitMarker};
    let mut fixture = Fixture::new();
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .unwrap();
    fixture.append(0);
    fixture.node.flush_index().unwrap();
    let config = stop(&mut fixture);
    let index_path = config.index_path.clone().unwrap();
    let marker = CommitMarker {
        format: crate::compaction::MARKER_FORMAT,
        old_wal_generation: 0,
        new_wal_generation: 1,
        walless: false,
        work_dir: fixture.directory.join("work"),
        staged_segments: Vec::new(),
        replaced_segments: Vec::new(),
        live_docs_kept: false,
        manifest_kept: true,
    };
    write_marker(&index_path, &marker).unwrap();
    let rewritten = wal::gen_dir(&wal::wal_dir(&index_path), 1);
    let sidecar = crate::node::live_docs_sidecar_path(&index_path);
    let manifest = SegmentCatalog::manifest_path(&crate::node::segments_root(&index_path));
    let before = std::fs::read(&manifest).unwrap();

    let refusal = match std::panic::catch_unwind(|| NodeServiceImpl::open(config, None)) {
        Ok(Err(refusal)) => refusal,
        Ok(Ok(_)) => panic!("the open went on past a marker without its manifest copy"),
        Err(_) => panic!("the open panicked instead of refusing"),
    };
    let named = marker_path(&index_path).display().to_string();
    assert!(
        refusal.contains("resolve by hand") && refusal.contains(&named),
        "{refusal}"
    );
    assert!(rewritten.is_dir() && sidecar.is_file() && marker_path(&index_path).is_file());
    assert_eq!(std::fs::read(&manifest).unwrap(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marker_without_its_manifest_copy_refuses_the_open_before_any_change() {
    tokio::task::spawn_blocking(run_marker_without_its_copy)
        .await
        .unwrap();
}

/// A filesystem that refuses hard links refuses the run before it writes
/// the new generation.
fn run_link_probe_refusal() {
    let fixture = Fixture::new();
    fixture.append(0);
    fixture.node.flush_index().unwrap();
    let index_path = fixture.config.index_path.clone().unwrap();
    let mut link = index_path.as_os_str().to_owned();
    link.push(format!(".link-probe-{}.link", std::process::id()));
    // A directory where the probe links makes the link fail.
    let link = std::path::PathBuf::from(link);
    std::fs::create_dir(&link).unwrap();
    let status = fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .expect_err("the probe fails");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(status.message().contains("as a hard link"), "{status}");
    assert!(!wal::gen_dir(&wal::wal_dir(&index_path), 1).exists());
    assert!(!marker_path(&index_path).exists());

    std::fs::remove_dir(&link).unwrap();
    fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filesystem_refusing_hard_links_refuses_the_run_on_the_wal_path() {
    tokio::task::spawn_blocking(run_link_probe_refusal)
        .await
        .unwrap();
}

/// A sidecar the cutover cannot keep refuses the run before its marker:
/// nothing is copied, moved or left pending, and the run goes through once
/// the cause is cleared.
fn run_keep_refused() {
    let fixture = Fixture::new();
    fixture.append(0);
    fixture.node.flush_index().unwrap();
    let index_path = fixture.config.index_path.clone().unwrap();
    let live = crate::node::live_docs_sidecar_path(&index_path);
    let _ = std::fs::remove_file(&live);
    // A directory cannot be hard-linked.
    std::fs::create_dir(&live).unwrap();
    let status = fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .expect_err("the keep fails");
    assert!(
        status.message().contains("keep the live-docs sidecar"),
        "{status}"
    );
    let root = crate::node::segments_root(&index_path);
    assert!(!manifest_backup_path(&root).exists());
    assert!(!marker_path(&index_path).exists());
    assert!(!wal::gen_dir(&wal::wal_dir(&index_path), 1).exists());
    assert!(fixture
        .node
        .state
        .read()
        .unwrap()
        .pending_compaction
        .is_none());

    std::fs::remove_dir(&live).unwrap();
    assert!(!crate::compaction::default_work_dir(&index_path).exists());
    fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sidecar_the_cutover_cannot_keep_refuses_it_before_the_marker_on_the_wal_path() {
    tokio::task::spawn_blocking(run_keep_refused).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ambiguous_commit_keeps_both_wal_generations_and_refuses_the_feed() {
    tokio::task::spawn_blocking(|| {
        let fixture = Fixture::new();
        fixture.append(0);
        fixture.node.flush_index().unwrap();
        FAIL_COMMIT.with(|fail| fail.set(Some(CommitFault::SyncIo)));
        let error = fixture
            .node
            .compact_shard(&CompactShardRequest::default())
            .unwrap_err();
        assert!(
            error.message().contains("settlement is uncertain"),
            "{error}"
        );
        assert!(fixture.node.flush_index().is_err());
        let status = read_wal_from(&fixture.node, 1).unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let dir = wal::wal_dir(fixture.config.index_path.as_ref().unwrap());
        for generation in [0, 1] {
            assert!(wal::gen_dir(&dir, generation).is_dir());
        }
    })
    .await
    .unwrap();
}

/// The newest log generation on disk, where a split reads the log.
fn newest_generation(fixture: &Fixture) -> std::path::PathBuf {
    let index = fixture.config.index_path.as_ref().unwrap();
    crate::reshard::resolve_gen(&crate::wal::wal_dir(index)).unwrap()
}

/// The generation the shard's log is in.
fn live_generation(fixture: &Fixture) -> u64 {
    let guard = crate::node::read_shard(&fixture.node.state);
    guard.wal.as_ref().unwrap().generation()
}

/// The generation in a log directory's manifest.
fn generation_of(dir: &std::path::Path) -> u64 {
    crate::wal::read_manifest(dir).unwrap().generation
}

/// With a cutover pending its closing flush, the newest generation on disk
/// is one a restart rolls back: a split that read it there would follow a
/// log its source no longer has.
fn run_pending_generation_rolls_back() {
    let mut fixture = Fixture::new();
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    compact_failing_the_removal(&fixture);
    let on_disk = generation_of(&newest_generation(&fixture));
    let config = stop(&mut fixture);
    fixture.node = NodeServiceImpl::open(config, None).unwrap();
    assert_ne!(on_disk, live_generation(&fixture), "the reopen rolled back");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pending_cutover_has_a_generation_on_disk_that_a_restart_rolls_back() {
    tokio::task::spawn_blocking(run_pending_generation_rolls_back)
        .await
        .unwrap();
}

/// Settling the log for a split on an idle shard runs the closing flush,
/// so the generation a split then reads is the one a restart serves.
fn run_settle_closes_the_cutover() {
    let mut fixture = Fixture::new();
    fixture.append(0);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    compact_failing_the_removal(&fixture);
    let settled = fixture.node.settle_log_for_copy().unwrap();
    let pending = crate::node::read_shard(&fixture.node.state)
        .pending_compaction
        .is_some();
    assert!(!pending, "the closing flush ran");
    assert_eq!(settled, newest_generation(&fixture));
    let config = stop(&mut fixture);
    fixture.node = NodeServiceImpl::open(config, None).unwrap();
    assert_eq!(generation_of(&settled), live_generation(&fixture));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settling_the_log_for_a_split_closes_a_pending_cutover() {
    tokio::task::spawn_blocking(run_settle_closes_the_cutover)
        .await
        .unwrap();
}

/// A compaction that cuts over after the settle step and is rolled back
/// by a restart: the split reads the generation the step named, which the
/// restart keeps. After the next compaction, a tail of that generation is
/// refused, not answered from the new log under the same number.
fn run_cutover_after_settle() {
    let mut fixture = Fixture::new();
    fixture.append(0);
    fixture.node.flush_index().unwrap();
    let settled = fixture.node.settle_log_for_copy().unwrap();
    let generation = generation_of(&settled);
    // The log the settle step names: the request below is refused for its
    // generation, not for a log it fails to name.
    let log_id = crate::wal::read_manifest(&settled).unwrap().log_id;
    assert!(!log_id.is_empty());
    fixture.append(0);
    fixture.append(0);
    compact_failing_the_removal(&fixture);
    assert_ne!(
        newest_generation(&fixture),
        settled,
        "the cutover made a newer one"
    );
    let config = stop(&mut fixture);
    fixture.node = NodeServiceImpl::open(config, None).unwrap();
    assert_eq!(live_generation(&fixture), generation);
    fixture.append(1);
    fixture.append(1);
    fixture.node.flush_index().unwrap();
    let mut work = fixture.config.index_path.clone().unwrap().into_os_string();
    work.push(".compact");
    let _ = std::fs::remove_dir_all(&work);
    fixture
        .node
        .compact_shard(&CompactShardRequest::default())
        .unwrap();
    assert_ne!(live_generation(&fixture), generation);
    let request = crate::pb::ReadWalRequest {
        generation,
        after_clock: 0,
        log_id,
    };
    let status = fixture
        .node
        .read_wal_prefix(&request)
        .err()
        .expect("a tail of the settled generation is refused");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_after_the_settle_step_is_not_followed() {
    tokio::task::spawn_blocking(run_cutover_after_settle)
        .await
        .unwrap();
}
