//! The old shared layout fails the start and lists all of it; the shell
//! commands it prints, run as printed, move the shards whose place is
//! certain, and the rest is named for a decision by hand.

use std::path::Path;

use crate::node::{NodeConfig, NodeServiceImpl};

use super::collection_root_tests::{agent_over, collection_agent, file_sizes, placement};
use super::placed_tests::data_dir;
use super::ServedShard;

/// The layout the reviewer met: films placed an s0, books split its
/// configured s0 (the marker), a split of s1 never finished, an old
/// shard is named like the new unnamed root, and books' s5 is a relative
/// link.
fn old_layout(dir: &Path) {
    std::fs::create_dir_all(dir.join("s0")).unwrap();
    placement("s0", "films").write(&dir.join("s0")).unwrap();
    std::fs::create_dir_all(dir.join("retired")).unwrap();
    std::fs::write(dir.join("retired/s0"), "split by action 1\n").unwrap();
    std::fs::create_dir_all(dir.join("s1.split")).unwrap();
    std::fs::create_dir_all(dir.join("unnamed")).unwrap();
    placement("unnamed", "")
        .write(&dir.join("unnamed"))
        .unwrap();
    std::fs::create_dir_all(dir.join("elsewhere/s5")).unwrap();
    placement("s5", "books")
        .write(&dir.join("elsewhere/s5"))
        .unwrap();
    std::os::unix::fs::symlink("elsewhere/s5", dir.join("s5")).unwrap();
}

/// The printed commands: the lines after "run:" up to the blank line.
fn printed_commands(error: &str) -> String {
    let (_, after) = error
        .split_once("With the node stopped, run:\n")
        .expect(error);
    after.split("\n\n").next().unwrap().to_string()
}

fn run_shell(commands: &str) {
    let status = std::process::Command::new("/bin/sh")
        .arg("-ec")
        .arg(commands)
        .status()
        .unwrap();
    assert!(status.success(), "{commands}");
}

#[tokio::test]
async fn the_printed_commands_move_only_what_is_certain() {
    let dir = data_dir("old-layout-shell");
    old_layout(&dir);
    let before = file_sizes(&dir);
    let films = collection_agent(&dir, "films", &NodeConfig::default());
    let error = films.open_placed().await.unwrap_err();
    assert_eq!(file_sizes(&dir), before, "the check moved files");
    let (_tx, shutdown) = tokio::sync::watch::channel(false);
    assert_eq!(films.start(shutdown).err(), Some(error.clone()));
    assert!(films.lease().is_none());
    let commands = printed_commands(&error);
    let shard = dir.join("collection/films/shards");
    assert_eq!(
        commands,
        format!(
            "mkdir -p '{}'\nmv '{}' '{}'",
            shard.display(),
            dir.join("s0").display(),
            shard.join("s0").display()
        ),
        "{error}"
    );
    for (path, why) in [
        ("retired", "do not name a collection"),
        ("s1.split", "staging of a split of shard \"s1\""),
        ("unnamed", "is inside it"),
        ("s5", "a link"),
    ] {
        let line = format!("{}: ", dir.join(path).display());
        let listed = error.lines().find(|l| l.starts_with(&line)).expect(&line);
        assert!(listed.contains(why), "{why:?} in {listed}");
    }
    assert!(
        error.contains("\"Moving from the shared layout\""),
        "{error}"
    );
    run_shell(&commands);
    let error = films.open_placed().await.unwrap_err();
    assert!(!error.contains("With the node stopped"), "{error}");
    decide_by_hand(&dir).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// What the docs tell the operator to do with the rest, then the start:
/// films serves its s0, books' split-out s0 stays out, and books' s5
/// and the unnamed shard open from their new places.
async fn decide_by_hand(dir: &Path) {
    run_shell(&format!(
        "cd '{d}'\nrm -r s1.split\nmkdir -p collection/books/retired\n\
         mv retired/s0 collection/books/retired/s0\nrmdir retired\n\
         mv unnamed aside\nmkdir -p unnamed/shards\nmv aside unnamed/shards/unnamed\n\
         mkdir -p collection/books/shards\nmv elsewhere/s5 collection/books/shards/s5\n\
         rm s5\nrmdir elsewhere\n",
        d = dir.display()
    ));
    assert_eq!(opened(dir, "films", Vec::new()).await.0, ["s0"]);
    assert_eq!(opened(dir, "", Vec::new()).await.0, ["unnamed"]);
    let source = NodeServiceImpl::new(None, NodeConfig::default());
    let configured = vec![ServedShard::configured(
        "s0",
        source,
        "http://127.0.0.1:1",
        None,
    )];
    let (ids, served) = opened(dir, "books", configured).await;
    assert_eq!(ids, ["s5"]);
    assert!(
        !served.contains(&"s0".to_string()),
        "books serves its split-out s0: {served:?}"
    );
}

/// The placed shards an agent of `collection` opens, and what it serves.
async fn opened(
    dir: &Path,
    collection: &str,
    configured: Vec<ServedShard>,
) -> (Vec<String>, Vec<String>) {
    let agent = agent_over(dir, collection, &NodeConfig::default(), configured);
    let mut ids = agent
        .open_placed()
        .await
        .unwrap_or_else(|e| panic!("{collection}: {e}"));
    ids.sort();
    let served = agent.shard_ids();
    agent.stop();
    (ids, served)
}

/// A node on a disk that keeps case may hold S0 and s0 from before the
/// check; a restart opens both. Only a new placement is checked.
#[tokio::test]
async fn shards_that_differ_by_case_already_on_disk_still_open() {
    let dir = data_dir("case-pair-restart");
    let books = collection_agent(&dir, "books", &NodeConfig::default());
    for id in ["S0", "s0"] {
        let shard = books.shard_dir(id).unwrap();
        std::fs::create_dir_all(&shard).unwrap();
        placement(id, "books").write(&shard).unwrap();
    }
    let mut opened = books.open_placed().await.unwrap();
    opened.sort();
    assert_eq!(opened, ["S0", "s0"]);
    books.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// An entry under shards/ that is not a readable directory fails the
/// open by name instead of leaving a shard closed without a word.
#[tokio::test]
async fn an_unreadable_entry_under_shards_fails_the_open() {
    let dir = data_dir("dangling-shard");
    let books = collection_agent(&dir, "books", &NodeConfig::default());
    let shards = books
        .shard_dir("s0")
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    std::fs::create_dir_all(&shards).unwrap();
    std::os::unix::fs::symlink("../../elsewhere/s0", shards.join("s0")).unwrap();
    let error = books.open_placed().await.unwrap_err();
    assert!(
        error.contains(&format!("{} cannot be read", shards.join("s0").display())),
        "{error}"
    );
    std::fs::remove_file(shards.join("s0")).unwrap();
    std::fs::write(shards.join("s1"), "").unwrap();
    let error = books.open_placed().await.unwrap_err();
    assert!(error.contains("is not a directory"), "{error}");
    let _ = std::fs::remove_dir_all(&dir);
}
