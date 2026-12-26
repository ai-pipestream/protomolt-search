//! A node that dies at each step of the write that seals its tail. The
//! shard's directory is copied there and opened: what died is cut or kept,
//! and the shard flushes again and answers as one that never died.

use super::wal_clock::{compacts_to_what_it_serves, delete_row, replayable_log};
use super::*;
use crate::pb::node_service_server::NodeService;
use crate::pb::{Bm25QueryRequest, TermStatsRequest};
use crate::segments::write_steps::{copied_at_each_step, Step};

/// Four flushed rows, one of them deleted.
fn flushed_shard(label: &str) -> (NodeConfig, NodeServiceImpl) {
    let (config, node) = wal_shard(label);
    flush_rows(&node, "row", 4);
    delete_row(&node, 1);
    node.flush_index().unwrap();
    (config, node)
}

/// Flush `node` and return the shards a process that died at each step of
/// the segment's write leaves.
fn killed_while_flushing(config: &NodeConfig, node: &NodeServiceImpl) -> Vec<(Step, NodeConfig)> {
    let (flushed, copies) = copied_at_each_step(shard_dir(config), || node.flush_index());
    flushed.unwrap();
    let steps: Vec<Step> = copies.iter().map(|(step, _)| *step).collect();
    assert_eq!(steps, Step::ALL);
    let index = config.index_path.as_ref().unwrap().file_name().unwrap();
    copies
        .into_iter()
        .map(|(step, directory)| {
            let index_path = Some(directory.join(index));
            let config = config.clone();
            (
                step,
                NodeConfig {
                    index_path,
                    ..config
                },
            )
        })
        .collect()
}

/// Every live row's text, and every row a term search and a vector search
/// find, with their scores.
#[derive(Debug, PartialEq)]
pub(super) struct Answers {
    pub(super) texts: Vec<String>,
    lexical: Vec<(u64, f32)>,
    dense: Vec<(i64, f32)>,
}

pub(super) fn answers(node: &NodeServiceImpl) -> Answers {
    let texts = served_texts(node);
    let runtime = tokio::runtime::Handle::current();
    let lexical = runtime.block_on(async {
        let terms = vec!["common".to_string()];
        let request = TermStatsRequest {
            terms: terms.clone(),
            ..Default::default()
        };
        let stats = NodeService::term_stats(node, Request::new(request)).await;
        let stats = stats.unwrap().into_inner();
        let request = Bm25QueryRequest {
            terms,
            k: 100,
            global_doc_count: stats.doc_count,
            global_total_doc_length: stats.total_doc_length,
            global_doc_frequencies: stats.doc_frequencies,
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation,
            ..Default::default()
        };
        let found = NodeService::bm25_query(node, Request::new(request)).await;
        let hits = found.unwrap().into_inner().hits;
        hits.iter().map(|hit| (hit.doc_id, hit.score)).collect()
    });
    let guard = read_shard(&node.state);
    let index = guard.index.as_ref().unwrap();
    let live: Vec<bool> = (0..index.len())
        .map(|row| !guard.live_docs.is_deleted(row))
        .collect();
    let query = crate::harness::unit_vectors(1, DIM, 101);
    let found = index
        .try_search_with_mask(&query, texts.len(), Some(&live))
        .unwrap();
    let dense = found.slots.into_iter().zip(found.scores).collect();
    let answers = Answers {
        texts,
        lexical,
        dense,
    };
    assert_eq!(answers.lexical.len(), answers.texts.len(), "{answers:?}");
    assert_eq!(answers.dense.len(), answers.texts.len(), "{answers:?}");
    answers
}

/// The directories under the shard's `segments/`, all of which its manifest
/// names.
pub(super) fn only_published_segments(config: &NodeConfig) {
    let root = segments_root(config.index_path.as_ref().unwrap());
    let manifest = crate::segments::SegmentCatalog::read_manifest(&root);
    let mut published: Vec<String> = manifest
        .unwrap()
        .unwrap()
        .segments
        .into_iter()
        .map(|segment| segment.segment_id)
        .collect();
    published.sort();
    let mut there: Vec<String> = std::fs::read_dir(root.join("segments"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    there.sort();
    assert_eq!(there, published);
}

/// Ingest and flush after the restart, reopen, and hold the shard to what
/// `expected` answers.
fn flushes_again(config: &NodeConfig, expected: &Answers, case: &str) {
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    append_rows(&node, "again", 3);
    node.flush_index()
        .unwrap_or_else(|refusal| panic!("{case}: {refusal}"));
    assert_eq!(&answers(&node), expected, "{case}");
    only_published_segments(config);
    drop(node);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(&answers(&node), expected, "{case}, reopened");
    replayable_log(config, &node);
    compacts_to_what_it_serves(&node);
    drop(node);
    remove_shard(config);
}

/// The answers of a shard that took the same rows and never died: with
/// the later rows and the later delete when `published`.
fn undisturbed(published: bool) -> Answers {
    let (config, node) = flushed_shard("seal-undisturbed");
    if published {
        append_rows(&node, "later", 2);
        delete_row(&node, 2);
        node.flush_index().unwrap();
    }
    append_rows(&node, "again", 3);
    node.flush_index().unwrap();
    let answers = answers(&node);
    drop(node);
    remove_shard(&config);
    answers
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_killed_at_any_step_of_a_seal_flushes_again() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = flushed_shard("seal-killed");
        append_rows(&node, "later", 2);
        delete_row(&node, 2);
        let killed = killed_while_flushing(&config, &node);
        drop(node);
        remove_shard(&config);
        for (step, config) in killed {
            let published = step == Step::ManifestRenamed;
            let expected = undisturbed(published);
            assert_eq!(expected.texts.len(), if published { 7 } else { 6 });
            flushes_again(&config, &expected, &format!("killed at {step:?}"));
        }
    })
    .await
    .unwrap();
}

/// The node that died was itself clearing what an earlier one left: some
/// of the directory's files are gone, its record among them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_killed_while_it_clears_a_leftover_segment_flushes_again() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = flushed_shard("seal-half-cleared");
        append_rows(&node, "later", 2);
        let killed = killed_while_flushing(&config, &node);
        drop(node);
        remove_shard(&config);
        let expected = undisturbed(false);
        for (step, config) in killed {
            if step == Step::Renamed {
                let root = segments_root(config.index_path.as_ref().unwrap());
                let left = root.join("segments").join("seg-00000002");
                assert!(left.join("segment.json").exists());
                std::fs::remove_file(left.join("segment.json")).unwrap();
                std::fs::remove_file(left.join("documents.bm25")).unwrap();
                flushes_again(&config, &expected, "half cleared");
            } else {
                remove_shard(&config);
            }
        }
    })
    .await
    .unwrap();
}
