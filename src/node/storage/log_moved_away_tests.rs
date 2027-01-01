//! Somebody moves the folder of the shard's log away, and older logs are beside it.

use super::super::install_crash::install;
use super::*;

/// How a shard comes to have an older log beside its own.
#[derive(Clone, Copy, Debug, PartialEq)]
enum After {
    Compaction,
    TwoCompactions,
    Image,
    /// The shard lost its log while it ran.
    Loss,
}

const EACH: [After; 4] = [
    After::Compaction,
    After::TwoCompactions,
    After::Image,
    After::Loss,
];

/// A shard with an older log. That one ends with a delete that means another row now, and is
/// for as many rows as the shard has. Returns its newest log too, which the node has not
/// been started in.
fn shard_with_an_older_log(after: After) -> (NodeConfig, NodeServiceImpl, PathBuf) {
    let (config, node) = wal_shard("moved-away");
    flush_rows(&node, "row", 6);
    delete(&node, &[1]).unwrap();
    node.flush_index().unwrap();
    match after {
        After::Compaction => compacts_to_what_it_serves(&node),
        After::TwoCompactions => {
            compacts_to_what_it_serves(&node);
            delete(&node, &[0]).unwrap();
            node.flush_index().unwrap();
            compacts_to_what_it_serves(&node);
        }
        After::Loss => {
            append_rows(&node, "unsealed", 1);
            loses_records(&config, &node);
            look_after(&node.sealer);
        }
        After::Image => {
            let (from, source) = wal_shard("moved-away-image");
            flush_rows(&source, "image", 6);
            install(&source, &node).unwrap();
            drop(source);
            remove_shard(&from);
        }
    }
    // As many rows as the older log is for.
    let rows = served_texts(&node).len() as u64;
    flush_rows(&node, "later", 6 - rows.min(6));
    let newest = newest_gen(&logs_of(&config)).unwrap().unwrap().dir;
    (config, node, newest)
}

fn refusal(config: &NodeConfig) -> String {
    let refused = NodeServiceImpl::open(config.clone(), None).map(drop);
    refused.unwrap_err()
}

/// The start says which log is gone, applies nothing of the older one, and goes on once the
/// folder is back or said to be lost.
#[test]
fn an_older_log_is_not_gone_on_in_when_the_newest_is_moved_away() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _inside = runtime.enter();
    for after in EACH {
        let (config, node, newest) = shard_with_an_older_log(after);
        let served = served_texts(&node);
        drop(node);
        let aside = logs_of(&config).with_extension("aside");
        std::fs::rename(&newest, &aside).unwrap();
        let before = files_in(&logs_of(&config));
        let refused = refusal(&config);
        let name = newest.file_name().unwrap().to_str().unwrap();
        assert!(refused.contains("that folder is gone"), "{refused}");
        assert!(refused.contains(&format!("{name}.broken")), "{refused}");
        assert_eq!(files_in(&logs_of(&config)), before, "{after:?}");
        crate::wal::latest_gen(&logs_of(&config)).unwrap_err();

        std::fs::rename(&aside, &newest).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node), served, "{after:?}, the folder is back");
        let generation = log_of(&node).generation;
        drop(node);

        std::fs::rename(&newest, newest.with_extension("broken")).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node), served, "{after:?}, a new log");
        assert_eq!(log_of(&node).generation, generation + 1, "{after:?}");
        let node = reopen(&config, node);
        assert_eq!(served_texts(&node), served, "{after:?}, started again");
        drop(node);

        // The folder is lost, and an empty one says so.
        let next = newest_gen(&logs_of(&config)).unwrap().unwrap().dir;
        std::fs::remove_dir_all(&next).unwrap();
        assert!(refusal(&config).contains("make an empty folder"));
        std::fs::create_dir(next.with_extension("broken")).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node), served, "{after:?}, an empty folder");
        drop(node);
        remove_shard(&config);
    }
}

/// An older version wrote the logs and no word of which is the newest. The start that
/// refuses the damaged one writes it down, because its folder is moved next.
#[test]
fn a_refused_start_remembers_the_log_that_it_refuses() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _inside = runtime.enter();
    for after in EACH {
        let (config, node, newest) = shard_with_an_older_log(after);
        delete(&node, &[2]).unwrap();
        node.flush_index().unwrap();
        delete(&node, &[3]).unwrap();
        node.flush_index().unwrap();
        let served = served_texts(&node);
        drop(node);
        std::fs::remove_file(logs_of(&config).join("newest-log.toml")).unwrap();
        let markers = crate::wal::markers_path(&newest);
        let mut bytes = std::fs::read(&markers).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(&markers, bytes).unwrap();
        assert!(refusal(&config).contains(".broken"), "{after:?}");
        let aside = logs_of(&config).with_extension("aside");
        std::fs::rename(&newest, &aside).unwrap();
        assert!(
            refusal(&config).contains("that folder is gone"),
            "{after:?}"
        );

        std::fs::rename(&aside, newest.with_extension("broken")).unwrap();
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node), served, "{after:?}");
        drop(node);
        remove_shard(&config);
    }
}

/// With no other log beside it, the next one begins over the rows that the shard has.
#[test]
fn a_shard_whose_only_log_is_moved_away_begins_the_next() {
    let (config, node) = wal_shard("moved-away-only");
    flush_rows(&node, "row", 4);
    drop(node);
    std::fs::remove_dir_all(crate::wal::gen_dir(&logs_of(&config), 0)).unwrap();
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(log_of(&node).generation, 1);
    assert_eq!(served_texts(&node).len(), 4);
    let node = reopen(&config, node);
    assert_eq!(log_of(&node).generation, 1);
    drop(node);
    remove_shard(&config);
}

/// A shard and its log come back from a backup, over a shard that has gone on. As a whole
/// it starts as it was. With the newer note still there it is refused, and it starts once
/// that is gone, as the refusal says.
#[test]
fn a_backup_starts_with_its_own_log() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _inside = runtime.enter();
    for keeps_the_note in [false, true] {
        let (config, node) = wal_shard("moved-away-backup");
        flush_rows(&node, "row", 4);
        delete(&node, &[1]).unwrap();
        node.flush_index().unwrap();
        let served = served_texts(&node);
        drop(node);
        let shard = shard_dir(&config);
        let backup = files_in(shard);
        let note = logs_of(&config).join("newest-log.toml");
        assert!(backup.contains_key(&note));

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        flush_rows(&node, "later", 2);
        compacts_to_what_it_serves(&node);
        drop(node);
        let newer = std::fs::read(&note).unwrap();
        assert_ne!(newer, backup[&note]);
        std::fs::remove_dir_all(shard).unwrap();
        for (path, bytes) in &backup {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, bytes).unwrap();
        }
        if keeps_the_note {
            std::fs::write(&note, newer).unwrap();
            let before = files_in(shard);
            let refused = refusal(&config);
            assert!(refused.contains("are a backup"), "{refused}");
            assert_eq!(files_in(shard), before);
            std::fs::remove_file(&note).unwrap();
        }
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node), served);
        flush_rows(&node, "again", 1);
        let node = reopen(&config, node);
        assert_eq!(served_texts(&node).len(), served.len() + 1);
        replayable_log(&config, &node);
        drop(node);
        remove_shard(&config);
    }
}

/// An image names no log of the shard that it is of.
#[test]
fn an_image_has_no_note_of_the_newest_log() {
    let (config, node) = wal_shard("moved-away-export");
    flush_rows(&node, "row", 3);
    let staged = shard_dir(&config).join("export");
    node.export_snapshot_blocking(&staged).unwrap();
    let names = files_in(&staged).into_keys();
    let names: Vec<_> = names.map(|path| path.display().to_string()).collect();
    assert!(!names.is_empty());
    assert!(!names
        .iter()
        .any(|it| it.contains("newest-log") || it.contains(".wal/")));
    drop(node);
    remove_shard(&config);
}
