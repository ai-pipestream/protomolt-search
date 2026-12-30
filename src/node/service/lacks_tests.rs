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
        }),
        ..Default::default()
    }
}

/// `a` lost its files, and each of `copies` can have rows of the shard.
fn lacks(copies: Vec<ShardReplicaState>) -> Lacks {
    Lacks {
        node_id: "a".into(),
        first_log_id: "log-0".into(),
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
