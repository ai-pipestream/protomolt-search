//! What a cutover does between landing its marker and serving the new rows: it
//! waits for the disk several times, with the shard open for searches, and
//! whatever happens meanwhile the shard has either its old rows or the new ones.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::channel;
use std::sync::Mutex;

use super::cutover_lock::{compact, flush_held_past_its_seal};
use super::staged_crash::copy_directory;
use super::wal_install::{append_rows, assert_no_leftovers, wal_shard};
use super::walless_fixture::{open_walless, served_texts, walless_fixture};
use super::*;
use crate::disk_watch::watched;
use crate::pb::node_service_server::NodeService;

/// A shard with six flushed rows or more, one of them deleted.
pub(super) struct Shard {
    pub(super) index_path: PathBuf,
    pub(super) node: NodeServiceImpl,
    config: NodeConfig,
}

impl Shard {
    fn with_a_log(label: &str) -> Self {
        let (config, node) = wal_shard(label);
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        let index_path = config.index_path.clone().unwrap();
        Self::with_a_delete(index_path, node, config)
    }

    fn without_a_log(label: &str) -> Self {
        let (index_path, node) = walless_fixture(label, 60);
        let config = node.config.clone();
        Self::with_a_delete(index_path, node, config)
    }

    fn with_a_delete(index_path: PathBuf, node: NodeServiceImpl, config: NodeConfig) -> Self {
        let shard = Self {
            index_path,
            node,
            config,
        };
        shard.delete(1);
        shard.node.flush_index().unwrap();
        shard
    }

    fn delete(&self, row: u64) {
        delete(&self.node, row);
    }

    pub(super) fn directory(&self) -> &Path {
        self.index_path.parent().unwrap()
    }

    /// Open the shard as it is in `directory`.
    pub(super) fn open_in(&self, directory: &Path) -> NodeServiceImpl {
        let index_path = directory.join(self.index_path.file_name().unwrap());
        match self.config.wal {
            true => NodeServiceImpl::open(
                NodeConfig {
                    index_path: Some(index_path),
                    ..self.config.clone()
                },
                None,
            )
            .unwrap(),
            false => open_walless(&index_path),
        }
    }

    /// What the cutover waits for the disk to have, in this order.
    pub(super) fn waits(&self) -> Vec<PathBuf> {
        let root = crate::node::segments_root(&self.index_path);
        let mut set = SegmentCatalog::manifest_path(&root).into_os_string();
        set.push(format!(".tmp-{}", std::process::id()));
        let mut waits = vec![self.directory().to_path_buf()];
        if self.config.wal {
            waits.push(wal::wal_dir(&self.index_path));
        }
        waits.extend([set.into(), root]);
        waits
    }

    /// Compact on this thread, with `look` called before each wait for the disk
    /// from the cutover's marker on, those after the cutover included. It gets
    /// their number, from 0.
    pub(super) fn compact_looking(
        &self,
        mut look: impl FnMut(usize, &Path) + 'static,
    ) -> Result<CompactShardResponse, Status> {
        let marker = marker_path(&self.index_path);
        let mut waits = 0;
        let watcher = move |path: &Path| {
            if waits > 0 || marker.exists() {
                look(waits, path);
                waits += 1;
            }
        };
        watched(watcher, || compact(&self.node))
    }

    /// Compact it with `change` made once the new segment list has its name, and
    /// check that the cutover was rolled back.
    fn compact_changed(&self, mut change: impl FnMut() + 'static) -> Status {
        let last = self.waits().len() - 1;
        let status = self
            .compact_looking(move |wait, _| {
                if wait == last {
                    change();
                }
            })
            .expect_err("the shard changed");
        assert!(!marker_path(&self.index_path).exists());
        status
    }

    pub(super) fn remove(self) {
        std::fs::remove_dir_all(self.directory()).unwrap();
    }
}

fn delete(node: &NodeServiceImpl, row: u64) {
    let mut guard = crate::node::write_shard(&node.state);
    let answer = node.delete_documents_locked(&mut guard, &[row], None);
    assert_eq!(answer.unwrap().deleted, 1);
}

pub(super) fn sorted(mut texts: Vec<String>) -> Vec<String> {
    texts.sort();
    texts
}

/// Run `case` for a shard with a log and for one without.
pub(super) async fn for_both(label: &'static str, case: fn(Shard)) {
    tokio::task::spawn_blocking(move || {
        case(Shard::with_a_log(label));
        case(Shard::without_a_log(label));
    })
    .await
    .unwrap();
}

/// However slow the disk is, no search waits for it while a compaction puts its files
/// in place: nobody has the shard's lock at a wait, its two short holds of the lock
/// included. The flush that closes the compaction has it, for the live-docs sidecar,
/// for the removal of the marker and for the note of the newest log, and for nothing
/// else.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn searches_go_on_at_every_wait_of_a_cutover_for_the_disk() {
    for_both("open-at-each-wait", |shard| {
        let of_the_cutover = shard.waits();
        let (tell, told) = channel();
        let (node, marker) = (shard.node.clone(), marker_path(&shard.index_path));
        let look = move |path: &Path| {
            let open = node.state.try_read().is_ok();
            let wait = (path.to_path_buf(), open, marker.exists());
            tell.send(wait).unwrap();
        };
        watched(look, || compact(&shard.node)).unwrap();
        let waits: Vec<_> = told.try_iter().collect();
        let behind_the_marker = waits.iter().skip_while(|(.., landed)| !landed);
        let first: Vec<_> = behind_the_marker.map(|(path, ..)| path.clone()).collect();
        assert_eq!(first[..of_the_cutover.len()], of_the_cutover);

        let held = waits.into_iter().filter(|(_, open, _)| !open);
        let held: Vec<_> = held.map(|(path, _, landed)| (path, landed)).collect();
        let folder = shard.directory().to_path_buf();
        let settling = crate::compaction::settlement::settlement_path(&shard.index_path);
        let mut of_the_closing_flush = vec![
            (folder.clone(), true),
            (settling, true),
            (folder.clone(), true),
            (folder.clone(), false),
            (folder, false),
        ];
        if shard.config.wal {
            // The note that names the shard's newest log.
            of_the_closing_flush.push((wal::wal_dir(&shard.index_path), false));
        }
        assert_eq!(held, of_the_closing_flush);
        shard.remove();
    })
    .await;
}

/// Take back what the disk does not have for sure yet when it is asked for
/// `wait`: a name given last, or the bytes of a new file.
fn lose_what_is_not_synced(wait: &Path, index_path: &Path) {
    let root = crate::node::segments_root(index_path);
    let log = wal::wal_dir(index_path);
    if wait.starts_with(&root) && wait != root {
        std::fs::write(wait, b"").unwrap();
    } else if wait == root {
        let set = SegmentCatalog::manifest_path(&root);
        std::fs::copy(manifest_backup_path(&root), set).unwrap();
    } else if wait == log {
        let staged = default_work_dir(index_path).join("wal");
        std::fs::rename(wal::gen_dir(&log, 1), wal::gen_dir(&staged, 1)).unwrap();
    } else {
        std::fs::remove_file(marker_path(index_path)).unwrap();
    }
}

/// Copies of a shard's directory as a process that dies there leaves it.
#[derive(Default)]
struct Crashes(std::sync::Arc<Mutex<Vec<PathBuf>>>);

impl Crashes {
    fn take_at(taken: &Mutex<Vec<PathBuf>>, directory: &Path) -> PathBuf {
        let mut taken = taken.lock().unwrap();
        let copy = directory.with_extension(format!("crashed-{}", taken.len()));
        copy_directory(directory, &copy).unwrap();
        taken.push(copy.clone());
        copy
    }

    /// Every copy opens with `rows` and the list of segments that was there
    /// before, and compacts. Returns how many there were, and how many of them died
    /// while the marker's removal was settled.
    fn open_with(&self, shard: &Shard, rows: &[String], set: &[u8]) -> (usize, usize) {
        let taken = std::mem::take(&mut *self.0.lock().unwrap());
        let mut unsettled = 0;
        for copy in &taken {
            let index_path = copy.join(shard.index_path.file_name().unwrap());
            let settling = crate::compaction::settlement::settlement_path(&index_path);
            if settling.exists() {
                unsettled += 1;
            }
            let node = shard.open_in(copy);
            assert!(!settling.exists());
            assert_eq!(served_texts(&node), rows, "{}", copy.display());
            let root = crate::node::segments_root(&index_path);
            let now = std::fs::read(SegmentCatalog::manifest_path(&root)).unwrap();
            assert!(now == set, "{}: another list of segments", copy.display());
            assert!(!marker_path(&index_path).exists());
            compact(&node).unwrap();
            assert_eq!(sorted(served_texts(&node)), sorted(rows.to_vec()));
            assert_no_leftovers(&index_path);
            drop(node);
            std::fs::remove_dir_all(copy).unwrap();
        }
        (taken.len(), unsettled)
    }
}

/// A process that dies at a wait, or a machine that stops there and loses what
/// the disk had not confirmed, leaves the old rows, all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_at_any_wait_of_a_cutover_leaves_the_old_rows() {
    for_both("crash-at-each-wait", |shard| {
        let before = served_texts(&shard.node);
        let set = SegmentCatalog::manifest_path(&crate::node::segments_root(&shard.index_path));
        let set = std::fs::read(set).unwrap();
        let crashes = Crashes::default();
        let (taken, waits) = (std::sync::Arc::clone(&crashes.0), shard.waits().len());
        let (directory, index_path) = (shard.directory().to_path_buf(), shard.index_path.clone());
        shard
            .compact_looking(move |wait, path| {
                if wait >= waits {
                    return;
                }
                Crashes::take_at(&taken, &directory);
                let stopped = Crashes::take_at(&taken, &directory);
                let path = match path.strip_prefix(&directory).unwrap() {
                    itself if itself.as_os_str().is_empty() => stopped.clone(),
                    inside => stopped.join(inside),
                };
                lose_what_is_not_synced(&path, &stopped.join(index_path.file_name().unwrap()));
            })
            .unwrap();
        assert_eq!(crashes.open_with(&shard, &before, &set), (2 * waits, 0));
        shard.remove();
    })
    .await;
}

/// A shard fenced once the new list of segments is on disk keeps its old rows:
/// the cutover is rolled back with the shard open, and a crash at any wait of
/// that leaves the same rows. The marker goes last, so the next open goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_rolled_back_at_its_end_survives_a_crash_at_any_wait() {
    for_both("rolled-back-at-the-end", |shard| {
        let before = served_texts(&shard.node);
        let set = SegmentCatalog::manifest_path(&crate::node::segments_root(&shard.index_path));
        let set = std::fs::read(set).unwrap();
        let crashes = Crashes::default();
        let (taken, last) = (std::sync::Arc::clone(&crashes.0), shard.waits().len() - 1);
        let (directory, node) = (shard.directory().to_path_buf(), shard.node.clone());
        let status = shard
            .compact_looking(move |wait, path| {
                assert!(node.state.try_read().is_ok(), "{}", path.display());
                if wait == last {
                    node.fence_ingest("it moves".into());
                }
                if wait >= last {
                    Crashes::take_at(&taken, &directory);
                }
            })
            .expect_err("the shard is fenced");
        assert!(status.message().contains("it moves"), "{status}");
        assert_eq!(served_texts(&shard.node), before);
        let (opened, unsettled) = crashes.open_with(&shard, &before, &set);
        assert!(opened > 6, "only {opened} copies");
        assert_eq!(unsettled, 3);

        // The shard itself goes on as if there had been no compaction.
        shard.node.lift_ingest_fence("it moves");
        shard.delete(3);
        let mut left = before;
        left.remove(2);
        shard.node.flush_index().unwrap();
        compact(&shard.node).unwrap();
        assert_eq!(sorted(served_texts(&shard.node)), sorted(left.clone()));
        let reopened = shard.open_in(shard.directory());
        assert_eq!(sorted(served_texts(&reopened)), sorted(left));
        shard.remove();
    })
    .await;
}

/// The hits of a search for a word in every row, and the texts of the rows.
async fn search(node: &NodeServiceImpl) -> Result<Vec<String>, Status> {
    use crate::pb::{Bm25QueryRequest, GetDocumentsRequest, TermStatsRequest};
    let request = TermStatsRequest {
        terms: vec!["common".into()],
        ..Default::default()
    };
    let stats = NodeService::term_stats(node, tonic::Request::new(request)).await?;
    let stats = stats.into_inner();
    let request = Bm25QueryRequest {
        terms: vec!["common".into()],
        k: 100,
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.doc_frequencies,
        expected_stats_epoch: stats.stats_epoch,
        expected_stats_incarnation: stats.stats_incarnation,
        ..Default::default()
    };
    let found = NodeService::bm25_query(node, tonic::Request::new(request)).await?;
    let request = GetDocumentsRequest {
        doc_ids: found
            .into_inner()
            .hits
            .iter()
            .map(|hit| hit.doc_id)
            .collect(),
        ..Default::default()
    };
    let rows = NodeService::get_documents(node, tonic::Request::new(request)).await?;
    Ok(rows
        .into_inner()
        .documents
        .into_iter()
        .map(|row| row.text)
        .collect())
}

/// Searches that run all through a compaction that is rolled back find the same
/// rows as before, at every wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn searches_find_every_row_all_through_a_cutover_that_is_rolled_back() {
    let shard = tokio::task::spawn_blocking(|| Shard::with_a_log("searched-throughout"))
        .await
        .unwrap();
    let expected = search(&shard.node).await.unwrap();
    assert_eq!(expected.len(), 5);
    let over = std::sync::Arc::new(AtomicBool::new(false));
    let answered = std::sync::Arc::new(AtomicU64::new(0));
    let searcher = tokio::spawn({
        let (node, over) = (shard.node.clone(), over.clone());
        let (answered, expected) = (answered.clone(), expected.clone());
        async move {
            while !over.load(Ordering::Acquire) {
                assert_eq!(search(&node).await.unwrap(), expected);
                answered.fetch_add(1, Ordering::AcqRel);
            }
        }
    });
    let shard = tokio::task::spawn_blocking(move || {
        let (node, last) = (shard.node.clone(), shard.waits().len() - 1);
        let (seen, lasts) = (answered.clone(), searcher.abort_handle());
        let status = shard.compact_looking(move |wait, _| {
            if wait == last {
                node.fence_ingest("it moves".into());
            }
            // The disk is slow: two searches begin and end at each wait.
            let until = seen.load(Ordering::Acquire) + 3;
            let began = std::time::Instant::now();
            while seen.load(Ordering::Acquire) < until && !lasts.is_finished() {
                let waited = began.elapsed().as_secs();
                assert!(waited < 60, "the searches stand still at wait {wait}");
                std::thread::yield_now();
            }
        });
        assert!(status.unwrap_err().message().contains("it moves"));
        over.store(true, Ordering::Release);
        (shard, searcher)
    })
    .await
    .unwrap();
    let (shard, searcher) = shard;
    searcher.await.unwrap();
    assert_eq!(search(&shard.node).await.unwrap(), expected);
    shard.remove();
}

/// A row written past the gate while the cutover publishes is not in the new
/// rows, so those never take the place of the old ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_during_the_publication_is_kept_and_the_cutover_rolled_back() {
    for_both("changed-at-the-end", |shard| {
        let mut expected = served_texts(&shard.node);
        expected.remove(3);
        let node = shard.node.clone();
        let status = shard.compact_changed(move || delete(&node, 4));
        assert_eq!(status.code(), tonic::Code::Aborted);
        assert!(status.message().contains("compact it again"), "{status}");
        assert_eq!(served_texts(&shard.node), expected);
        shard.node.flush_index().unwrap();
        assert_eq!(served_texts(&shard.open_in(shard.directory())), expected);
        compact(&shard.node).unwrap();
        assert_eq!(sorted(served_texts(&shard.node)), sorted(expected));
        shard.remove();
    })
    .await;
}

/// A primary that takes over names the log before in its own, which adds no
/// record. The new log names it too, or the cutover does not happen.
#[cfg(feature = "net")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_taken_in_during_the_publication_is_not_forgotten() {
    tokio::task::spawn_blocking(|| {
        let shard = Shard::with_a_log("taken-in-meanwhile");
        let before = crate::wal::EarlierLog {
            log_id: "the log before".into(),
            end_clock: 3,
        };
        let names_it = |shard: &Shard| {
            let guard = crate::node::read_shard(&shard.node.state);
            let named = guard.wal.as_ref().unwrap().manifest().passed_through();
            named.contains(&before)
        };
        let (node, log) = (shard.node.clone(), before.clone());
        let status =
            shard.compact_changed(move || node.takes_in(vec![log.clone()], false).unwrap());
        assert_eq!(status.code(), tonic::Code::Aborted);
        assert!(names_it(&shard));
        compact(&shard.node).unwrap();
        assert!(names_it(&shard), "the new log does not name it");
        shard.remove();
    })
    .await
    .unwrap();
}

/// One named before the cutover publishes has it prepare again.
#[cfg(feature = "net")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_taken_in_before_the_publication_is_named_by_the_new_log() {
    use segment_staging_hook::{install_at, Point};
    tokio::task::spawn_blocking(|| {
        let shard = Shard::with_a_log("taken-in-before");
        let before = crate::wal::EarlierLog {
            log_id: "the log before".into(),
            end_clock: 3,
        };
        let log = before.clone();
        install_at(Point::CommitStaged, shard.index_path.clone(), move |node| {
            node.takes_in(vec![log], false)
        });
        compact(&shard.node).unwrap();
        let guard = crate::node::read_shard(&shard.node.state);
        let log = guard.wal.as_ref().unwrap();
        assert_eq!(log.generation(), 1);
        assert!(log.manifest().passed_through().contains(&before));
        drop(guard);
        shard.remove();
    })
    .await
    .unwrap();
}

/// Nothing is swapped in beside files that another image has the place of.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_image_installed_halfway_during_the_publication_ends_the_cutover() {
    for_both("half-installed-meanwhile", |shard| {
        let before = served_texts(&shard.node);
        let node = shard.node.clone();
        let status = shard.compact_changed(move || {
            crate::node::write_shard(&node.state).half_installed = Some("no room".into());
        });
        assert!(status.message().contains("no room"), "{status}");
        assert_eq!(served_texts(&shard.node), before);
        shard.remove();
    })
    .await;
}

/// A flush past its seal when the cutover publishes replaces the file of the
/// deletes only when that is over: a rollback puts back the file it found, and
/// would bring back a row whose delete the flush has reported durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_waits_for_the_publication_and_keeps_its_deletes() {
    for_both("late-flush", |shard| {
        let mut expected = served_texts(&shard.node);
        expected.remove(3);
        shard.delete(4);
        let mut finish = Some(flush_held_past_its_seal(&shard.node, &shard.index_path));
        let (node, last) = (shard.node.clone(), shard.waits().len() - 1);
        let (tell, told) = channel();
        let mut flush = None;
        let status = shard.compact_looking(move |wait, _| {
            if let Some(finish) = finish.take() {
                flush = Some(std::thread::spawn(finish));
            }
            if wait == last {
                // Long enough for a flush that does not wait.
                std::thread::sleep(std::time::Duration::from_millis(200));
                let flush = flush.take().unwrap();
                assert!(!flush.is_finished(), "the flush did not wait");
                node.fence_ingest("it moves".into());
                tell.send(flush).unwrap();
            }
        });
        assert!(status.unwrap_err().message().contains("it moves"));
        told.recv().unwrap().join().unwrap().unwrap();
        assert_eq!(served_texts(&shard.open_in(shard.directory())), expected);
        shard.remove();
    })
    .await;
}

/// A reader of the log is told of the compaction, not to clear its marker away
/// by hand, and a split that wants the log's files gets those of the new log.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readers_of_the_log_wait_for_the_cutover() {
    tokio::task::spawn_blocking(|| {
        let shard = Shard::with_a_log("log-read-meanwhile");
        let (node, waits) = (shard.node.clone(), shard.waits().len());
        let (tell, told) = channel();
        shard
            .compact_looking(move |wait, _| {
                if wait == 0 {
                    let node = node.clone();
                    tell.send(std::thread::spawn(move || node.settle_log_for_copy()))
                        .unwrap();
                }
                if wait < waits {
                    let refused = node.read_wal_prefix(&Default::default()).err().unwrap();
                    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
                    let message = refused.message();
                    assert!(message.contains("a compaction cutover"), "{message}");
                    assert!(!message.contains("by hand"), "{message}");
                    let guard = crate::node::read_shard(&node.state);
                    let refused = node.check_no_stranded_marker(&guard).unwrap_err();
                    assert!(refused.message().contains("is publishing its rows"));
                }
            })
            .unwrap();
        let log = told.recv().unwrap().join().unwrap().unwrap();
        assert_eq!(log, wal::gen_dir(&wal::wal_dir(&shard.index_path), 1));
        shard.remove();
    })
    .await
    .unwrap();
}

/// A rollback that can't finish stops the shard, as any write that panics, and
/// the next open finishes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rollback_that_stops_halfway_stops_the_shard() {
    use crate::compaction::rollback::INTERRUPT_ROLLBACK;
    for_both("stops-halfway", |shard| {
        let before = served_texts(&shard.node);
        let (node, last) = (shard.node.clone(), shard.waits().len() - 1);
        let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = shard.compact_looking(move |wait, _| {
                if wait == last {
                    node.fence_ingest("it moves".into());
                    INTERRUPT_ROLLBACK.with(|steps| steps.set(Some(2)));
                }
            });
        }));
        assert!(stopped.is_err());
        assert!(shard.node.state.is_poisoned());
        assert!(marker_path(&shard.index_path).exists());
        assert_eq!(served_texts(&shard.open_in(shard.directory())), before);
        shard.remove();
    })
    .await;
}

/// The plane can keep a quiet report of the log before, which the new log's origin
/// names: a log compacted while it is held takes no record of a client either before
/// the plane has heard of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_log_stays_held_over_a_compaction() {
    tokio::task::spawn_blocking(|| {
        let shard = Shard::with_a_log("held-over");
        let held = |shard: &Shard| {
            let guard = crate::node::read_shard(&shard.node.state);
            guard.wal.as_ref().unwrap().holds_for_the_plane()
        };
        {
            let mut guard = crate::node::write_shard(&shard.node.state);
            guard.wal.as_mut().unwrap().hold_for_the_plane();
        }
        assert!(held(&shard));
        compact(&shard.node).unwrap();
        assert!(held(&shard), "a first write would tell nobody");
        shard.remove();
    })
    .await
    .unwrap();
}
