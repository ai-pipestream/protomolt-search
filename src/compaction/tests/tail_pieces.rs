//! A compaction over many rows written while it runs: it writes its copy of
//! them out in pieces under the write memory limit, and a run that fails or
//! dies leaves none of the pieces in what the shard serves.

use super::cutover_lock::compact;
use super::staged_crash::{copy_directory, remove_what_the_run_built};
use super::wal_install::{append_rows, reopen_serves_and_compacts, texts, wal_shard_under};
use super::walless_fixture::{served_texts, unpublished_outputs};
use super::*;
use crate::node::WriteMemory;
use crate::segments::write_steps::{watched, Step};
use crate::wal::LARGEST_READ;
use segment_staging_hook::{install_at, Point};

/// One row, so that the build writes one output and the others are pieces.
const BEFORE: u64 = 1;
/// Not whole blocks, so that some of the last piece is still in memory.
const LATE: u64 = 250;

/// The rows of [`append_rows`] as a loader sends them: a block of documents,
/// then their vectors. A block takes more of the log than a replay reads at a
/// time, so what it reads mostly ends between the two.
fn append_blocks(node: &NodeServiceImpl, prefix: &str, rows: u64) {
    const BLOCK: u64 = 40;
    let spec = body_spec();
    for from in (0..rows).step_by(BLOCK as usize) {
        let block = from..rows.min(from + BLOCK);
        for i in block.clone() {
            let text = format!("{prefix}{i} common");
            let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
            let document = crate::node::MaterializedDocument {
                doc: AddDocumentsRequest {
                    text,
                    analysis: Some(spec.clone()),
                    ..Default::default()
                },
                analyzed,
                vector: None,
                stable_routing_key: None,
            };
            let mut guard = crate::node::write_shard(&node.state);
            node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
                .unwrap();
        }
        let count = (block.end - block.start) as usize;
        let vectors = crate::harness::unit_vectors(count, 64, from);
        let batch =
            crate::pb::AddVectorsRequest::vectors_only(vectors, 64, crate::harness::TEST_MODEL);
        let mut guard = crate::node::write_shard(&node.state);
        node.apply_batch_locked(&mut guard, batch, None).unwrap();
    }
}

fn sorted(mut texts: Vec<String>) -> Vec<String> {
    texts.sort();
    texts
}

/// The bytes [`LATE`] rows take in a tail.
fn late_bytes(label: &str) -> u64 {
    let apart = WriteMemory::with_limit(u64::MAX);
    let (config, node) = wal_shard_under(&format!("{label}-measured"), apart.clone());
    append_rows(&node, "late", LATE);
    let bytes = apart.usage().unsealed_bytes;
    drop(node);
    remove(&config);
    bytes
}

fn remove(config: &NodeConfig) {
    let index_path = config.index_path.as_ref().unwrap();
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// The outputs of a compaction there are on disk.
fn outputs(index_path: &Path) -> usize {
    let segments = crate::node::segments_root(index_path).join("segments");
    std::fs::read_dir(segments)
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().starts_with("cmp-")
        })
        .count()
}

fn retire(node: &NodeServiceImpl, row: u64, by: Option<u64>) {
    let mut guard = crate::node::write_shard(&node.state);
    let done = match by {
        None => {
            let answer = node.delete_documents_locked(&mut guard, &[row], None);
            answer.unwrap().deleted
        }
        Some(new_doc_id) => {
            let pair = crate::pb::Replacement {
                old_doc_id: row,
                new_doc_id,
            };
            let answer = node.commit_replacements_locked(&mut guard, &[pair], None);
            answer.unwrap().committed
        }
    };
    assert_eq!(done, 1);
}

/// A flushed shard whose next compaction takes in [`LATE`] rows while it
/// runs, some four times what it holds of them in memory, with a delete
/// and a replacement among them that name rows of the first piece.
fn shard_with_a_long_tail_to_come(label: &str) -> (NodeConfig, NodeServiceImpl) {
    let memory = WriteMemory::with_limit(late_bytes(label));
    let (config, node) = wal_shard_under(label, memory);
    append_rows(&node, "row", BEFORE);
    node.flush_index().unwrap();
    let path = config.index_path.clone().unwrap();
    install_at(Point::LiveWalSyncing, path, |node| {
        append_blocks(node, "late", LATE);
        retire(node, BEFORE + 3, None);
        retire(node, BEFORE + 4, Some(BEFORE + LATE - 1));
        Ok(())
    });
    (config, node)
}

/// What the shard serves with that tail in.
fn with_the_tail() -> Vec<String> {
    let mut all = texts(&[("row", BEFORE), ("late", LATE)]);
    all.retain(|text| text != "late3 common" && text != "late4 common");
    sorted(all)
}

/// The copy is in several outputs before the cutover, and what is left of it
/// in memory counts and is smaller than one piece. The log came in smaller
/// pieces still.
fn check_the_copy(node: &NodeServiceImpl) {
    let memory = &node.config.write_memory;
    let live = crate::node::read_shard(&node.state).unsealed_bytes();
    let copy = memory.usage().unsealed_bytes - live;
    let limit = memory.limit_bytes().unwrap();
    assert!(
        0 < copy && copy < limit / 4,
        "{copy} bytes held under {limit}"
    );
    let read = LARGEST_READ.with(std::cell::Cell::get);
    assert!(
        0 < read && read < limit / 16,
        "{read} bytes read at once under {limit}"
    );
    let written = outputs(node.config.index_path.as_ref().unwrap());
    assert!(written >= 4, "{written} outputs");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_tail_is_written_out_in_pieces() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = shard_with_a_long_tail_to_come("tail-pieces");
        let path = config.index_path.clone().unwrap();
        install_at(Point::CaughtUp, path.clone(), |node| {
            check_the_copy(node);
            // The first names a row of a piece that is already written out.
            retire(node, BEFORE + 5, None);
            append_rows(node, "last", 2);
            Ok(())
        });
        let response = compact(&node).unwrap();
        let mut expected = with_the_tail();
        expected.retain(|text| text != "late5 common");
        expected.extend(texts(&[("last", 2)]));
        let expected = sorted(expected);
        assert_eq!(response.rows_before, BEFORE);
        assert_eq!(sorted(served_texts(&node)), expected);
        assert_eq!(unpublished_outputs(&path), Vec::<String>::new());
        assert_eq!(node.config.write_memory.usage().unsealed_bytes, 0);

        append_rows(&node, "after", 3);
        node.flush_index().unwrap();
        let served = served_texts(&node);
        assert_eq!(served.len(), expected.len() + 3);
        drop(node);
        reopen_serves_and_compacts(&config, served);
        remove(&config);
    })
    .await
    .unwrap();
}

/// A run that fails once it has written pieces out, before the cutover and
/// after it published, removes them all, and the shard serves on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_run_leaves_no_piece_behind() {
    use crate::compaction::cutover::FAIL_ADOPTION;
    tokio::task::spawn_blocking(|| {
        for after_publication in [false, true] {
            let label = format!("tail-pieces-failed-{after_publication}");
            let (config, node) = shard_with_a_long_tail_to_come(&label);
            let path = config.index_path.clone().unwrap();
            install_at(Point::CaughtUp, path.clone(), move |node| {
                check_the_copy(node);
                FAIL_ADOPTION.with(|fail| fail.set(after_publication));
                (after_publication.then_some(())).ok_or_else(|| "refused".into())
            });
            compact(&node).unwrap_err();
            assert_eq!(outputs(&path), 0);
            let live = crate::node::read_shard(&node.state).unsealed_bytes();
            assert_eq!(node.config.write_memory.usage().unsealed_bytes, live);
            assert_eq!(sorted(served_texts(&node)), with_the_tail());
            node.flush_index().unwrap();
            drop(node);
            let work = default_work_dir(&path);
            if work.exists() {
                std::fs::remove_dir_all(work).unwrap();
            }
            let node = NodeServiceImpl::open(config.clone(), None).unwrap();
            let served = served_texts(&node);
            assert_eq!(sorted(served.clone()), with_the_tail());
            drop(node);
            reopen_serves_and_compacts(&config, served);
            remove(&config);
        }
    })
    .await
    .unwrap();
}

/// The process dies before the commit marker lands, or after the pieces were
/// published and before the closing flush. Either way the next open serves
/// what the flush before the run made durable, and a published piece goes
/// with the cutover that is rolled back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_serves_none_of_the_pieces() {
    tokio::task::spawn_blocking(|| {
        for point in [Point::CommitStaged, Point::FlushSynced] {
            let published = point == Point::FlushSynced;
            let label = format!("tail-pieces-crash-{published}");
            let (config, node) = shard_with_a_long_tail_to_come(&label);
            let path = config.index_path.clone().unwrap();
            let directory = path.parent().unwrap().to_path_buf();
            let crashed = directory.with_extension("crashed");
            let copy = crashed.clone();
            install_at(point, path.clone(), move |_| {
                copy_directory(&directory, &copy).map_err(|error| error.to_string())
            });
            compact(&node).unwrap();
            assert_eq!(sorted(served_texts(&node)), with_the_tail());
            drop(node);
            remove(&config);

            let index_path = crashed.join(path.file_name().unwrap());
            assert_eq!(marker_path(&index_path).exists(), published);
            assert!(outputs(&index_path) >= 4);
            let config = NodeConfig {
                index_path: Some(index_path.clone()),
                ..config
            };
            let node = NodeServiceImpl::open(config.clone(), None).unwrap();
            assert_eq!(served_texts(&node), texts(&[("row", BEFORE)]));
            if published {
                assert_eq!(outputs(&index_path), 0);
            }
            drop(node);
            remove(&config);
        }
    })
    .await
    .unwrap();
}

/// Run the compaction and copy the shard's directory at every step of a
/// segment or manifest write from the third piece on, a segment's steps once:
/// what a process that dies there leaves.
fn killed_while_compacting(config: &NodeConfig, node: &NodeServiceImpl) -> Vec<(Step, NodeConfig)> {
    let index_path = config.index_path.clone().unwrap();
    let directory = index_path.parent().unwrap().to_path_buf();
    let copies = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let taken = std::rc::Rc::clone(&copies);
    let of = config.clone();
    let watch = move |step| {
        let mut taken = taken.borrow_mut();
        let of_a_manifest = matches!(step, Step::ManifestWritten | Step::ManifestRenamed);
        let seen = taken.iter().any(|(held, _)| *held == step);
        if outputs(&index_path) < 3 || (seen && !of_a_manifest) {
            return;
        }
        let copy = directory.with_extension(format!("killed-{}", taken.len()));
        copy_directory(&directory, &copy).unwrap();
        let config = NodeConfig {
            index_path: Some(copy.join(index_path.file_name().unwrap())),
            ..of.clone()
        };
        taken.push((step, config));
    };
    watched(watch, || compact(node)).unwrap();
    copies.take()
}

/// The process dies at any step of writing a piece, or of the manifests the
/// cutover writes. The next open serves the shard as the flush before the run
/// left it, takes rows, and compacts once the dead run's files are gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_at_any_step_of_a_piece_loses_nothing() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = shard_with_a_long_tail_to_come("tail-pieces-killed");
        let killed = killed_while_compacting(&config, &node);
        assert_eq!(sorted(served_texts(&node)), with_the_tail());
        drop(node);
        remove(&config);
        for step in Step::ALL {
            assert!(killed.iter().any(|(at, _)| *at == step), "{step:?}");
        }
        for (step, config) in killed {
            let index_path = config.index_path.clone().unwrap();
            let node = NodeServiceImpl::open(config.clone(), None).unwrap();
            let mut expected = texts(&[("row", BEFORE)]);
            assert_eq!(served_texts(&node), expected, "killed at {step:?}");
            append_rows(&node, "after", 3);
            node.flush_index().unwrap();
            drop(node);
            if default_work_dir(&index_path).exists() {
                remove_what_the_run_built(&index_path);
            }
            expected.extend(texts(&[("after", 3)]));
            reopen_serves_and_compacts(&config, expected);
            remove(&config);
        }
    })
    .await
    .unwrap();
}
