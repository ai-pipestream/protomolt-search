use super::*;
use crate::snapshot_repository::tests::manifest;

/// A copy on node `node_id` with `rows` rows, up to `clock` in the log of the image.
fn copy(node_id: &str, rows: u64, clock: u64) -> ShardReplicaState {
    ShardReplicaState {
        node_id: node_id.into(),
        addr: format!("http://{node_id}:1"),
        ready: true,
        rows,
        log_position: Some(LogPosition {
            wal_generation: 1,
            clock,
            log_id: "log-1".into(),
            made_from: None,
            earlier: Vec::new(),
            took_in: Vec::new(),
            quiet_since: None,
        }),
        ..Default::default()
    }
}

/// `a` lost its files, and each of `copies` can have rows of the shard.
fn lacks(copies: Vec<ShardReplicaState>) -> Lacks {
    Lacks {
        node_id: "a".into(),
        first_log_id: Some("log-0".into()),
        copies,
    }
}

fn from(node_id: &str) -> GivenBy {
    GivenBy {
        peer: Some(format!("http://{node_id}:1")),
        accepts_loss: false,
        asked: None,
    }
}

/// The copy that was lost never had a row, so no image lacks one of it.
#[test]
fn an_image_of_any_log_opens_a_shard_that_had_no_row() {
    let image = RepositoryManifest {
        wal_log_id: "of another".into(),
        ..manifest()
    };
    for (rows, clock, is_taken) in [(0, 0, true), (0, 3, false), (1, 3, false)] {
        let had = lacks(vec![copy("a", rows, clock)]);
        let taken = had.first_log_with(&image, &GivenBy::default());
        assert_eq!(taken.is_ok(), is_taken, "{rows} rows, clock {clock}");
        // The address of the shard itself says nothing more about the image.
        assert_eq!(had.first_log_with(&image, &from("a")).is_ok(), is_taken);
    }
}

/// An operator has made `c` the primary, so its rows are the ones that count, although
/// the lost copy had read further. Before that they are not all.
#[test]
fn the_image_of_the_primary_is_whole() {
    // The primary is in a log of its own by now.
    let image = RepositoryManifest {
        wal_log_id: "of c".into(),
        ..manifest()
    };
    let unsealed = RepositoryManifest {
        unsealed_rows: 1,
        ..image.clone()
    };
    for (role, ready, is_taken) in [
        (ShardReplicaRole::Primary, true, true),
        (ShardReplicaRole::Primary, false, false),
        (ShardReplicaRole::Replica, true, false),
    ] {
        let c = ShardReplicaState {
            role: role.into(),
            ready,
            ..copy("c", 2, 9)
        };
        let had = lacks(vec![copy("a", 3, 10), c]);
        let taken = had.first_log_with(&image, &from("c"));
        assert_eq!(taken.is_ok(), is_taken, "{role:?}, ready: {ready}");
        assert!(had.first_log_with(&image, &GivenBy::default()).is_err());
        assert!(had.first_log_with(&unsealed, &from("c")).is_err());
    }
}

/// Without clocks the place where the log of an image ends says nothing.
#[test]
fn an_image_without_clocks_is_not_known_to_be_whole() {
    let had = lacks(vec![copy("a", 2, 5)]);
    for wal_clocked in [true, false] {
        let image = RepositoryManifest {
            wal_generation: 1,
            wal_log_id: "log-1".into(),
            wal_high_watermark: 5,
            wal_clocked,
            ..manifest()
        };
        let taken = had.first_log_with(&image, &GivenBy::default());
        assert_eq!(taken.is_ok(), wal_clocked, "{taken:?}");
    }
}

/// Several shards can go under one name. The plane's primary says which one the lost copy
/// was of, unless that is the lost one and nobody else has its rows. It is never the order
/// in which the copies are listed.
#[test]
fn a_shard_lacks_the_rows_of_the_one_that_counts() {
    let of = |node_id: &str, rows, first_log_id: &str| ShardReplicaState {
        first_log_id: Some(first_log_id.into()),
        ..copy(node_id, rows, rows)
    };
    let (lost, before, good) = (of("a", 9, "new"), of("b", 8, "old"), of("c", 9, "new"));
    let nameless = of("d", 5, "");
    let unsaid = ShardReplicaState {
        first_log_id: None,
        ..nameless.clone()
    };
    let empty = of("c", 0, "new");
    type Case<'a> = (
        &'a [&'a ShardReplicaState],
        Option<&'a ShardReplicaState>,
        Option<&'a str>,
        &'a str,
    );
    let cases: [Case; 10] = [
        (&[&lost, &before, &good], Some(&lost), Some("new"), "ac"),
        (&[&before, &good], Some(&good), Some("new"), "c"),
        (&[&before, &good], Some(&before), Some("old"), "b"),
        (&[&before, &empty], Some(&empty), Some("new"), "c"),
        (&[&before, &good, &nameless], Some(&good), Some("new"), "c"),
        // Its node is of a version that names nothing, and it can be a copy.
        (&[&before, &good, &unsaid], Some(&good), Some("new"), "cd"),
        (&[&before, &nameless], Some(&nameless), Some(""), "d"),
        // The lost one may have begun anew itself, and an empty copy proves nothing.
        (&[&lost, &before], Some(&lost), None, "ab"),
        (&[&lost, &before, &empty], Some(&lost), None, "abc"),
        (&[&before], Some(&lost), Some("old"), "b"),
    ];
    for (copies, primary, name, counted) in cases {
        for is_turned in [false, true] {
            let mut listed: Vec<_> = copies.iter().map(|it| (*it).clone()).collect();
            if is_turned {
                listed.reverse();
            }
            let lacks = Lacks::of("a", listed, primary);
            assert_eq!(lacks.first_log_id.as_deref(), name, "{copies:?}");
            let mut nodes: Vec<_> = lacks.copies.iter().map(|it| it.node_id.as_str()).collect();
            nodes.sort_unstable();
            assert_eq!(nodes.concat(), counted, "{copies:?}");
        }
    }
}

/// Nobody knows which shard counts, so the image says it, and has to have the rows of that
/// one and of the lost copy here.
#[test]
fn an_image_says_which_shard_it_is_of() {
    let of = |node_id: &str, clock, first_log_id: &str| ShardReplicaState {
        first_log_id: Some(first_log_id.into()),
        ..copy(node_id, clock, clock)
    };
    let image = |first_log_id: &str| RepositoryManifest {
        wal_generation: 1,
        wal_log_id: "log-1".into(),
        wal_high_watermark: 5,
        wal_clocked: true,
        wal_first_log_id: first_log_id.into(),
        ..manifest()
    };
    let copies = vec![of("b", 5, "one"), of("c", 7, "two"), of("d", 5, "three")];
    let lacks = Lacks::of("a", copies.clone(), None);
    let taken = |lacks: &Lacks, name: &str| lacks.first_log_with(&image(name), &GivenBy::default());
    for name in ["one", "three"] {
        assert_eq!(taken(&lacks, name).unwrap(), name);
        assert!(lacks.can_be(name));
    }
    let too_old = taken(&lacks, "two").unwrap_err();
    assert!(too_old.message().contains("does not have all"), "{too_old}");
    for unknown in ["", "four"] {
        let refused = taken(&lacks, unknown).unwrap_err();
        assert!(
            refused.message().contains("none of the shards"),
            "{refused}"
        );
        assert!(!lacks.can_be(unknown));
    }
    // The last rows of the lost copy count until somebody gives them up.
    let lost = [vec![of("a", 6, "four")], copies].concat();
    assert!(taken(&Lacks::of("a", lost, None), "one").is_err());
}
