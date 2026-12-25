//! When a shard becomes a copy for its clients: not while a row of theirs goes
//! in, and no stream gets a yes after it.

use std::sync::mpsc::channel;
use std::sync::RwLockWriteGuard;

use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};

/// Why the split has closed the shard.
const REASON: &str = "it moves";

/// A shard of its own for the test `name`. It does not touch the disk.
fn node(name: &str) -> (NodeServiceImpl, PathBuf) {
    let path = std::env::temp_dir().join(format!("psearch-{name}-{}", std::process::id()));
    let config = NodeConfig {
        index_path: Some(path.clone()),
        ..Default::default()
    };
    (NodeServiceImpl::new(None, config), path)
}

/// What the closing tells first.
#[derive(Debug, PartialEq)]
enum Closing {
    WaitsForTheShard,
    IsDone,
}

/// A row asks for the fence and goes in under one hold of the shard. A closing
/// in between would leave a row in the copy that came after it.
#[test]
fn a_shard_is_not_closed_for_clients_while_a_row_goes_in() {
    type LetIn = fn(&NodeServiceImpl) -> Result<RwLockWriteGuard<'_, ShardState>, Status>;
    let rows: [(&str, LetIn); 2] = [
        ("stream", |node| node.write_in_stream()),
        ("single", |node| node.write_unfenced(Brings::Other)),
    ];
    for (row, let_in) in rows {
        let (node, path) = node(&format!("row-of-a-{row}"));
        let held = let_in(&node).unwrap();
        let (tell, told) = channel();
        let waits = tell.clone();
        install_at(Point::ShardAwaited, path, move |_| {
            waits.send(Closing::WaitsForTheShard).unwrap();
            Ok(())
        });
        let closing = node.clone();
        let closing = std::thread::spawn(move || {
            closing.fence_clients(REASON.to_string());
            tell.send(Closing::IsDone).unwrap();
        });
        assert_eq!(told.recv().unwrap(), Closing::WaitsForTheShard, "{row}");
        assert_eq!(node.ingest_fence(), None, "{row}");
        drop(held);
        closing.join().unwrap();
        assert_eq!(told.recv().unwrap(), Closing::IsDone, "{row}");
        let refused = let_in(&node).err().expect(row);
        assert!(refused.message().contains(REASON), "{row}: {refused}");
    }
}

/// The agent asks on every tick, and what waits for the shard holds up the
/// searches that come after it.
#[test]
fn a_shard_that_is_closed_for_clients_is_not_held_up_again() {
    let (node, path) = node("closed-again");
    node.fence_clients(REASON.to_string());
    install_at(Point::ShardAwaited, path, |_| panic!("it waits again"));
    node.fence_clients(REASON.to_string());
    assert_eq!(node.ingest_fence().as_deref(), Some(REASON));
}

/// Its split goes on then, and a client may finish the last row.
#[test]
fn a_shard_that_is_the_primary_again_is_no_copy() {
    let (node, _) = node("primary-again");
    node.fence_clients(REASON.to_string());
    node.fence_new_rows(REASON.to_string());
    for (sent, brings) in [("a write", Brings::Other), ("a replay", Brings::Replay)] {
        let refused = node.check_fence_for(brings).expect_err(sent);
        assert!(refused.message().ends_with(REASON), "{sent}: {refused}");
    }
}

/// The primary may not have what the stream has brought, and a client that
/// hears no yes sends it there.
#[tokio::test]
async fn a_stream_that_ends_as_its_shard_is_closed_for_clients_gets_no_yes() {
    let (node, _) = node("last-moment");
    for (brings, goes_on) in [
        (Brings::Part(RowPart::Document), false),
        (Brings::Replay, true),
    ] {
        let served = async {
            node.fence_clients(REASON.to_string());
            Ok(())
        };
        let answer = node.for_stream(brings).unless_fenced(served).await;
        assert_eq!(answer.is_ok(), goes_on, "{answer:?}");
        node.lift_ingest_fence(REASON);
    }
}
