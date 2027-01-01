//! A node that dies at each step of the install of another image. The shard's
//! directory is copied there and opened: it has one of the two images as a
//! whole, and takes writes on it.

use super::seal_crash::{answers, only_published_segments, Answers};
use super::wal_clock::{delete_row, replayable_log};
use super::*;
use crate::segments::write_steps::{copied_at_each_step, Step};

/// What a shard holds.
#[derive(Clone, Copy, Debug)]
struct Content {
    prefix: &'static str,
    rows: u64,
    /// The row that is deleted, after it was flushed.
    deleted: Option<u64>,
}

const EMPTY: Content = Content {
    prefix: "empty",
    rows: 0,
    deleted: None,
};
const WHOLE: Content = Content {
    prefix: "whole",
    rows: 4,
    deleted: None,
};
const WITH_A_DELETED_ROW: Content = Content {
    prefix: "deleted",
    rows: 6,
    deleted: Some(2),
};

/// What a shard answers with one of the images, and what it answers once it
/// has taken three more rows.
#[derive(Debug, PartialEq)]
struct Image {
    now: Answers,
    later: Answers,
}

fn shard_of(content: Content, wal: bool) -> (NodeConfig, NodeServiceImpl) {
    let config = NodeConfig {
        wal,
        ..shard_config(content.prefix, 0)
    };
    let node = NodeServiceImpl::new(Some(fresh_index()), config.clone());
    flush_rows(&node, content.prefix, content.rows);
    if let Some(row) = content.deleted {
        delete_row(&node, row);
        node.flush_index().unwrap();
    }
    (config, node)
}

/// Write to `node` and hold it to what it answers after another start.
fn image_of(config: &NodeConfig, node: NodeServiceImpl) -> Image {
    let now = answers(&node);
    append_rows(&node, "again", 3);
    node.flush_index().unwrap();
    let later = answers(&node);
    drop(node);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(answers(&node), later, "after another start");
    if config.wal {
        replayable_log(config, &node);
    }
    only_published_segments(config);
    drop(node);
    nothing_is_left(config);
    remove_shard(config);
    Image { now, later }
}

/// Of the install, beside what the shard has.
fn nothing_is_left(config: &NodeConfig) {
    let mut left: Vec<String> = std::fs::read_dir(shard_dir(config))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.contains(".snap-"))
        .collect();
    left.sort();
    assert!(left.is_empty(), "{left:?}");
}

/// The shard of `config` in another directory.
fn in_directory(config: &NodeConfig, directory: &Path) -> NodeConfig {
    let index = config.index_path.as_ref().unwrap().file_name().unwrap();
    NodeConfig {
        index_path: Some(directory.join(index)),
        ..config.clone()
    }
}

pub(super) fn install(source: &NodeServiceImpl, node: &NodeServiceImpl) -> Result<(), Status> {
    let staged = generation_tmp_dir(node.config().index_path.as_ref().unwrap());
    let exported = source.export_snapshot_blocking(&staged).unwrap();
    let mut manifest = RepositoryManifest::from_pb(&exported.manifest.unwrap()).unwrap();
    if manifest.live_rows == manifest.document_rows {
        // Without a deleted row an image needs no file of them.
        let file = "live-docs.bin";
        std::fs::remove_file(staged.join(file)).unwrap();
        manifest.artifacts.retain(|artifact| artifact.file != file);
    }
    let installed = node.install_staged_repository(&staged, &manifest);
    installed.map(|_| ())
}

/// Stop the install of `new` over `old` at each step, and the start after that
/// at each of its steps again.
fn stopped_at_each_step(old: Content, new: Content, wal: bool) {
    let case = format!("{new:?} over {old:?}, log {wal}");
    let (new_config, source) = shard_of(new, wal);
    let (config, node) = shard_of(old, wal);
    let (installed, stops) = copied_at_each_step(shard_dir(&config), || install(&source, &node));
    installed.unwrap_or_else(|refusal| panic!("{case}: {refusal}"));
    nothing_is_left(&config);
    let has_new = image_of(&new_config, source);
    assert_eq!(image_of(&config, node), has_new, "{case}");
    let (old_config, node) = shard_of(old, wal);
    let has_old = image_of(&old_config, node);

    assert_eq!(stops[0].0, Step::ImageStaged);
    // The decision, a move of the catalog at least, and the end.
    assert!(stops.len() > 3, "{case}: {stops:?}");
    for (step, (reached, directory)) in stops.into_iter().enumerate() {
        let expected = match reached {
            Step::ImageStaged => &has_old,
            Step::ImageMoved => &has_new,
            other => panic!("{case}: {other:?}"),
        };
        let config = in_directory(&config, &directory);
        let (node, again) =
            copied_at_each_step(&directory, || NodeServiceImpl::open(config.clone(), None));
        let node = node.unwrap_or_else(|refusal| panic!("{case}, stop {step}: {refusal}"));
        assert_eq!(&image_of(&config, node), expected, "{case}, stop {step}");
        for (second, (_, directory)) in again.into_iter().enumerate() {
            let case = format!("{case}, stop {step}, then {second}");
            let config = in_directory(&config, &directory);
            let node = NodeServiceImpl::open(config.clone(), None);
            let node = node.unwrap_or_else(|refusal| panic!("{case}: {refusal}"));
            assert_eq!(&image_of(&config, node), expected, "{case}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_killed_at_any_step_of_an_install_has_one_whole_image() {
    tokio::task::spawn_blocking(|| {
        for wal in [true, false] {
            stopped_at_each_step(WITH_A_DELETED_ROW, WHOLE, wal);
            stopped_at_each_step(WHOLE, WITH_A_DELETED_ROW, wal);
            stopped_at_each_step(EMPTY, WITH_A_DELETED_ROW, wal);
        }
    })
    .await
    .unwrap();
}

/// The process goes on with the old image when a move fails after the decision.
/// Its next start has the new one, so it takes no write until then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_install_that_fails_half_way_closes_the_shard_until_the_next_start() {
    tokio::task::spawn_blocking(|| {
        let (new_config, source) = shard_of(WHOLE, true);
        let (config, node) = shard_of(WITH_A_DELETED_ROW, true);
        let has_old = answers(&node);
        // The log of the new image has no room there.
        let logs = crate::wal::wal_dir(config.index_path.as_ref().unwrap());
        let in_the_way = crate::wal::gen_dir(&logs, 1);
        std::fs::create_dir_all(in_the_way.join("not a log")).unwrap();
        let failed = install(&source, &node).unwrap_err();
        assert!(failed.message().contains("install"), "{failed}");
        let vector = Some(crate::harness::unit_vectors(1, DIM, 3));
        let staged = generation_tmp_dir(config.index_path.as_ref().unwrap());
        let refusals = [
            append_row(&node, "late common".to_string(), vector).unwrap_err(),
            node.flush_index().unwrap_err(),
            node.export_snapshot_blocking(&staged).unwrap_err(),
        ];
        for refused in refusals {
            assert!(refused.message().contains("half way"), "{refused}");
        }
        assert_eq!(answers(&node), has_old);
        drop(node);
        std::fs::remove_dir_all(&in_the_way).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(image_of(&config, node), image_of(&new_config, source));
    })
    .await
    .unwrap();
}
