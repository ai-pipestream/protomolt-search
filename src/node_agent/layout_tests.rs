//! The old shared layout fails the start and lists all of it; the shell
//! commands it prints, run as printed, move the shards whose place is
//! certain, and the rest is named for a decision by hand.

use crate::test_support::ForkGuarded as _;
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
        .status_guarded()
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

/// An entry under shards/ that is not a readable directory is closed by
/// name instead of being passed over without a word.
#[tokio::test]
async fn an_unreadable_entry_under_shards_is_closed_by_name() {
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
    assert_eq!(books.open_placed().await, Ok(Vec::new()));
    let error = &books.closed_shards()["s0"].reason;
    assert!(
        error.contains(&format!("{} cannot be read", shards.join("s0").display())),
        "{error}"
    );
    std::fs::remove_file(shards.join("s0")).unwrap();
    std::fs::write(shards.join("s1"), "").unwrap();
    assert_eq!(books.open_placed().await, Ok(Vec::new()));
    let error = &books.closed_shards()["s1"].reason;
    assert!(error.contains("is not a directory"), "{error}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A copy of a shard beside it, and a shard already in its new place:
/// no command for either, so running the printed ones cannot put the
/// copy in service with the live shard inside it.
#[test]
fn two_records_of_one_shard_get_no_command() {
    for (case, dirs) in [
        ("a copy beside it", ["backup-s0", "s0"]),
        ("one already moved", ["collection/books/shards/s0", "s0"]),
    ] {
        let dir = data_dir("two-records");
        for name in dirs {
            std::fs::create_dir_all(dir.join(name)).unwrap();
            placement("s0", "books").write(&dir.join(name)).unwrap();
        }
        let error = super::check_data_dir_layout(&dir).unwrap_err();
        assert!(!error.contains("With the node stopped"), "{case}: {error}");
        let listed = |path: &str, why: &str| {
            let line = format!("{}: ", dir.join(path).display());
            let found = error.lines().find(|l| l.starts_with(&line));
            assert!(
                found.is_some_and(|l| l.contains(why)),
                "{case}: {path} {why:?} in {error}"
            );
        };
        // The documented step: keep the copy the shard id names, remove
        // the other, then the move is printed and runs.
        if case == "a copy beside it" {
            listed("backup-s0", "not the directory's own name");
            listed("s0", "backup-s0 also records shard \"s0\"");
            std::fs::remove_dir_all(dir.join("backup-s0")).unwrap();
        } else {
            listed("s0", "already exists");
            std::fs::remove_dir_all(dir.join("collection/books/shards/s0")).unwrap();
        }
        std::fs::write(dir.join("s0/kept"), b"").unwrap();
        let error = super::check_data_dir_layout(&dir).unwrap_err();
        run_shell(&printed_commands(&error));
        assert_eq!(super::check_data_dir_layout(&dir), Ok(()), "{case}");
        assert!(
            dir.join("collection/books/shards/s0/kept").is_file(),
            "{case}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Links: one to a placed shard is listed without a command; a
/// collection root on another disk and an unrelated link do not stop the
/// start.
#[test]
fn only_links_into_the_old_layout_are_listed() {
    let dir = data_dir("links");
    let other = data_dir("links-other-disk");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    std::os::unix::fs::symlink(&other, dir.join("collection")).unwrap();
    std::os::unix::fs::symlink(&other, dir.join("logs")).unwrap();
    std::os::unix::fs::symlink("nowhere", dir.join("dangling")).unwrap();
    assert_eq!(super::check_data_dir_layout(&dir), Ok(()));
    std::fs::create_dir_all(other.join("old-s0")).unwrap();
    placement("s0", "books")
        .write(&other.join("old-s0"))
        .unwrap();
    std::os::unix::fs::symlink(other.join("old-s0"), dir.join("s0")).unwrap();
    let error = super::check_data_dir_layout(&dir).unwrap_err();
    let line = format!(
        "{}: a link to a directory of the old layout",
        dir.join("s0").display()
    );
    assert!(error.contains(&line), "{error}");
    assert!(!error.contains("With the node stopped"), "{error}");
    let _ = (
        std::fs::remove_dir_all(&dir),
        std::fs::remove_dir_all(&other),
    );
}

/// A path with a single quote is printed as one shell word that the
/// shell runs as printed.
#[test]
fn a_quote_in_a_path_survives_the_shell() {
    let dir = data_dir("quote").join("it's data");
    std::fs::create_dir_all(dir.join("s0")).unwrap();
    placement("s0", "books").write(&dir.join("s0")).unwrap();
    let error = super::check_data_dir_layout(&dir).unwrap_err();
    run_shell(&printed_commands(&error));
    assert!(dir.join("collection/books/shards/s0/placed.toml").is_file());
    assert_eq!(super::check_data_dir_layout(&dir), Ok(()));
    let _ = std::fs::remove_dir_all(dir.parent().unwrap());
}

/// The offline slot-limit step refuses the old layout and writes nothing.
#[test]
fn the_slot_limit_step_refuses_the_old_layout() {
    let dir = data_dir("slot-limit-old-layout");
    std::fs::create_dir_all(dir.join("s0")).unwrap();
    placement("s0", "books").write(&dir.join("s0")).unwrap();
    let before = file_sizes(&dir);
    let error = super::set_placed_slot_limit(&dir, "books", "s0", 8192).unwrap_err();
    assert!(error.contains("old shared layout"), "{error}");
    assert_eq!(file_sizes(&dir), before);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A shard named like a root takes everything under it along when it
/// moves aside: no other shard may move there before it has.
#[test]
fn nothing_moves_into_a_shard_named_like_a_root() {
    for (id, collection) in [("collection", "books"), ("unnamed", "")] {
        let dir = data_dir("into-a-root-name");
        for name in [id, "s0"] {
            std::fs::create_dir_all(dir.join(name)).unwrap();
            placement(name, collection).write(&dir.join(name)).unwrap();
        }
        let error = super::check_data_dir_layout(&dir).unwrap_err();
        assert!(!error.contains("With the node stopped"), "{id}: {error}");
        // The documented step for it, then the printed one for the other.
        let shards = super::collection_root(&dir, collection)
            .unwrap()
            .join("shards");
        std::fs::rename(dir.join(id), dir.join("aside")).unwrap();
        std::fs::create_dir_all(&shards).unwrap();
        std::fs::rename(dir.join("aside"), shards.join(id)).unwrap();
        let error = super::check_data_dir_layout(&dir).unwrap_err();
        run_shell(&printed_commands(&error));
        assert_eq!(super::check_data_dir_layout(&dir), Ok(()), "{id}");
        for name in [id, "s0"] {
            assert!(shards.join(name).join("placed.toml").is_file(), "{id}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The same for a shard that moves to another collection's root: its
/// neighbour's command comes with the next start, once it is out of the way.
#[test]
fn a_shard_named_like_a_root_moves_before_what_goes_there() {
    for (id, own, other) in [("unnamed", "books", ""), ("collection", "", "books")] {
        let dir = data_dir("root-name-elsewhere");
        for (name, collection) in [(id, own), ("a0", other), ("s0", other)] {
            std::fs::create_dir_all(dir.join(name)).unwrap();
            placement(name, collection).write(&dir.join(name)).unwrap();
        }
        for _ in 0..2 {
            let error = super::check_data_dir_layout(&dir).unwrap_err();
            run_shell(&printed_commands(&error));
        }
        assert_eq!(super::check_data_dir_layout(&dir), Ok(()), "{id}");
        for (name, collection) in [(id, own), ("a0", other), ("s0", other)] {
            let root = super::collection_root(&dir, collection).unwrap();
            let placed = root.join("shards").join(name).join("placed.toml");
            assert!(placed.is_file(), "{id}: {name}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Split staging and the markers count through a link too: a marker left
/// out lets the split-out shard serve again.
#[test]
fn links_to_split_staging_and_markers_are_listed() {
    for name in ["s0.split", "retired"] {
        let dir = data_dir("linked-staging");
        let other = data_dir("linked-staging-other-disk");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&other).unwrap();
        std::os::unix::fs::symlink(&other, dir.join(name)).unwrap();
        let error = super::check_data_dir_layout(&dir).unwrap_err();
        let line = format!(
            "{}: a link to a directory of the old layout",
            dir.join(name).display()
        );
        assert!(error.contains(&line), "{error}");
        let _ = (
            std::fs::remove_dir_all(&dir),
            std::fs::remove_dir_all(&other),
        );
    }
}
