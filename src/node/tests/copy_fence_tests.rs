//! When a shard becomes a copy for its clients: not while a row of theirs goes
//! in, and no stream gets a yes after it.

use std::collections::BTreeMap;
use std::sync::mpsc::channel;
use std::sync::RwLockWriteGuard;

use tonic::Code;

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

/// It takes what its primary has, and may write its own rows anew. Nothing else
/// comes in before it is the primary itself.
#[test]
fn a_copy_that_follows_a_primary_takes_nothing_from_clients() {
    let (node, path) = node("follows");
    node.follow_a_primary(None);
    let turn = node.follow_turn();
    let let_in = [
        ("a replay", Brings::Replay(turn)),
        ("an image", Brings::Image(turn)),
        ("a compaction", Brings::Rewrite),
    ];
    let kept_out = [
        ("a document", Brings::Part(RowPart::Document)),
        ("a vector", Brings::Part(RowPart::Vector)),
        ("another write", Brings::Other),
    ];
    for (sent, brings) in let_in {
        node.check_fence_for(brings).expect(sent);
    }
    for (sent, brings) in kept_out {
        let refused = node.check_fence_for(brings).expect_err(sent);
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{sent}");
        assert!(refused.message().contains("another node has the primary"));
    }
    let calibration = crate::harness::embedded_backend_request(8, 4, &[0.0; 8], &[1.0; 8]);
    let refused = node.apply_backend_config(calibration).unwrap_err();
    assert!(refused.message().contains("another node has the primary"));
    // The searches that come later would wait each time that the agent asks.
    install_at(Point::ShardAwaited, path, |_| panic!("it waits again"));
    for known in [Some("http://c"), None] {
        node.follow_a_primary(known);
        let refused = node.check_fence_for(Brings::Other).unwrap_err();
        assert!(refused.message().contains("\"http://c\""), "{refused}");
    }
}

/// A copy that is the primary takes rows from clients, and nothing from the log
/// of another: no catch-up that began before it led, and no image.
#[test]
fn a_copy_that_leads_takes_rows_from_clients_and_none_from_another_log() {
    let (node, path) = node("leads");
    node.follow_a_primary(Some("http://c"));
    let turn = node.follow_turn();
    assert!(node.lead());
    let let_in = [
        ("a compaction", Brings::Rewrite),
        ("a document", Brings::Part(RowPart::Document)),
        ("a vector", Brings::Part(RowPart::Vector)),
        ("another write", Brings::Other),
        ("its own log", Brings::OwnLog),
    ];
    for (sent, brings) in let_in {
        node.check_fence_for(brings).expect(sent);
    }
    let kept_out = [
        ("a replay of its turn as a copy", Brings::Replay(turn)),
        ("a replay of no turn", Brings::Replay(None)),
        ("an image of its turn as a copy", Brings::Image(turn)),
        ("an operator's image", Brings::Image(None)),
    ];
    for (sent, brings) in kept_out {
        let refused = node.check_fence_for(brings).expect_err(sent);
        assert!(
            refused.message().contains("this copy is the primary"),
            "{sent}: {refused}"
        );
    }
    let calibration = crate::harness::embedded_backend_request(8, 4, &[0.0; 8], &[1.0; 8]);
    assert!(!node.apply_backend_config(calibration).unwrap());
    install_at(Point::ShardAwaited, path, |_| panic!("it waits again"));
    assert!(!node.lead());
}

/// A copy that has led since does not send clients to the primary from before that.
#[test]
fn a_copy_that_led_forgets_the_primary_before_it() {
    let (node, _) = node("forgets");
    node.follow_a_primary(Some("http://c"));
    node.lead();
    node.follow_a_primary(None);
    let refused = node.check_fence_for(Brings::Other).unwrap_err();
    let why = refused.message();
    assert!(why.contains("another node has the primary"), "{why}");
    assert!(!why.contains("http://c"), "{why}");
}

/// A copy that follows again takes only what the catch-up of its new turn sends.
/// One that began before is refused, and so is one that names no turn.
#[test]
fn a_copy_takes_only_the_replays_of_its_present_turn() {
    let (node, _) = node("turns");
    node.follow_a_primary(None);
    let first = node.follow_turn();
    node.lead();
    node.follow_a_primary(None);
    let now = node.follow_turn();
    assert_ne!(first, now);
    node.check_fence_for(Brings::Replay(now)).unwrap();
    node.check_fence_for(Brings::Image(now)).unwrap();
    for (sent, brings) in [
        ("a replay of before", Brings::Replay(first)),
        ("a replay of no turn", Brings::Replay(None)),
        ("an image of before", Brings::Image(first)),
    ] {
        let refused = node.check_fence_for(brings).expect_err(sent);
        assert!(refused.message().contains("turn"), "{sent}: {refused}");
    }
}

/// A shard that no control plane placed takes what it did before roles were
/// kept: replays and images that name no turn, an operator's restore among them.
#[test]
fn an_unplaced_shard_takes_replays_and_images_of_no_turn() {
    let (node, _) = node("unplaced");
    node.check_fence_for(Brings::Replay(None)).unwrap();
    node.check_fence_for(Brings::Image(None)).unwrap();
    node.check_fence_for(Brings::OwnLog).unwrap();
}

/// A compaction starts the log anew, and what catches up with that begins anew.
#[test]
fn a_copy_that_is_closed_for_a_move_is_not_compacted() {
    let (node, _) = node("closed-as-a-copy");
    node.follow_a_primary(None);
    node.check_ingest_fence().unwrap();
    node.fence_clients(REASON.to_string());
    let refused = node.check_ingest_fence().unwrap_err();
    assert!(refused.message().contains(REASON), "{refused}");
}

/// Who takes the write lock of a shard without asking for the fence on the
/// way, how often, and what keeps the write of a client out there. Everything
/// else goes through `write_unfenced` or `write_in_stream`.
const OTHER_WAYS: [(&str, usize, &str); 21] = [
    ("compaction/cutover.rs", 1, "asks right before it installs"),
    (
        "compaction/from_segments.rs",
        1,
        "asks right before it installs",
    ),
    (
        "compaction/publish.rs",
        3,
        "asks again right before it swaps, and puts no row of its own",
    ),
    ("compaction/shadow/tail.rs", 2, "syncs the log as it is"),
    ("node/ingest/mutations/binding.rs", 1, "opens the shard"),
    ("node/publication/maintenance.rs", 2, "changes no row"),
    ("node/publication/mod.rs", 1, "only reads the shard"),
    ("node/service/attach.rs", 3, "opens the shard"),
    ("node/service/fence.rs", 1, "is the way that asks"),
    ("node/service/open.rs", 1, "opens the shard"),
    (
        "node/snapshot/export.rs",
        1,
        "notes the logs a new primary has taken in, and no row",
    ),
    (
        "node/storage/kept_rows.rs",
        2,
        "brings back what its log has",
    ),
    (
        "node/storage/last_flush.rs",
        2,
        "puts to disk what the shard has",
    ),
    (
        "node/storage/log_hand_over.rs",
        2,
        "writes the shard's next log, and no row",
    ),
    (
        "node/storage/log_healing.rs",
        2,
        "writes the log's own files anew, and no row",
    ),
    ("node/storage/seal.rs", 2, "puts to disk what the shard has"),
    (
        "node/storage/seal_flush.rs",
        3,
        "puts to disk what the shard has",
    ),
    ("node/service/closed.rs", 1, "changes no row"),
    (
        "node/service/write_call.rs",
        1,
        "changes no row, and the claim asks after it",
    ),
    ("node/vectors/mod.rs", 1, "asks on the next line"),
    ("replication/live_fixture.rs", 1, "belongs to tests"),
];

/// A write that takes the lock in a new place fails here until somebody has
/// decided whether it has to ask.
#[test]
fn every_way_to_the_write_lock_of_a_shard_is_known() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = BTreeMap::new();
    let mut directories = vec![root.clone()];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            if path.is_dir() && name != "tests" {
                directories.push(path);
            } else if name.ends_with(".rs") && !name.ends_with("tests.rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                let ways = ["write_shard(", "state.write()", "state.try_write()"];
                let taken: usize = ways.iter().map(|way| text.matches(way).count()).sum();
                let file = path.strip_prefix(&root).unwrap().to_str().unwrap();
                found.insert(file.to_string(), taken);
            }
        }
    }
    // `write_shard` itself, and the two ways it takes the lock.
    assert_eq!(
        found.insert("node/shard/state/mod.rs".to_string(), 0),
        Some(3)
    );
    found.retain(|_, taken| *taken > 0);
    let known = OTHER_WAYS.map(|(file, taken, _)| (file.to_string(), taken));
    assert_eq!(found, BTreeMap::from(known));
}

/// Its split goes on then, and a client may finish the last row.
#[test]
fn a_shard_that_is_the_primary_again_is_no_copy() {
    let (node, _) = node("primary-again");
    node.fence_clients(REASON.to_string());
    node.fence_new_rows(REASON.to_string());
    for (sent, brings) in [
        ("a write", Brings::Other),
        ("a replay", Brings::Replay(None)),
    ] {
        let refused = node.check_fence_for(brings).expect_err(sent);
        assert!(refused.message().ends_with(REASON), "{sent}: {refused}");
    }
}

/// Its client hears what the shard has, also when the shard closes as the call comes to
/// its end. A call that goes on for longer is cut off, because the shard would never
/// move, and a new one can be sent again.
#[tokio::test]
async fn a_call_has_a_round_to_end_before_its_shard_closes() {
    let (node, _) = node("last-call");
    let close = || node.close_after_open_rows(REASON);
    let begin = || node.for_stream(Brings::Part(RowPart::Document));
    for (closes, ends) in [(false, true), (true, true), (true, false)] {
        let served = async {
            let _call = node.claim_ingest().unwrap();
            assert_eq!(close(), crate::node::Closing::WaitsForClients);
            let too_late = begin().unless_fenced(async { Ok(()) }).await;
            assert_eq!(too_late.unwrap_err().code(), Code::Unavailable);
            if closes {
                assert_eq!(close(), crate::node::Closing::Closed);
            }
            if !ends {
                std::future::pending::<()>().await;
            }
            Ok(())
        };
        match begin().unless_fenced(served).await {
            Ok(()) => assert!(ends),
            Err(cut_off) => {
                assert!(!ends, "{cut_off}");
                assert_eq!(cut_off.code(), Code::FailedPrecondition);
                assert!(cut_off.message().contains("so far is in the shard"));
            }
        }
        assert_eq!(close(), crate::node::Closing::Closed);
        node.lift_ingest_fence(REASON);
    }
}

/// A call begins as its shard closes. Either it has its place first, and the shard gives
/// it a round, or it is refused with nothing stored, and can be sent again.
#[test]
fn a_call_that_begins_as_its_shard_closes_can_be_sent_again() {
    const TURNS: u32 = 20_000;
    let (node, _) = node("begins-as-it-closes");
    let (both, is_closed) = (std::sync::Barrier::new(2), std::sync::Barrier::new(2));
    let closes = || {
        let close = |turn| {
            both.wait();
            // So that the two meet at another step each time.
            (0..turn % 64).for_each(|_| std::hint::spin_loop());
            let closing = node.close_after_open_rows(REASON);
            is_closed.wait();
            closing
        };
        (0..TURNS).map(close).collect::<Vec<_>>()
    };
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    let runtime = runtime.unwrap();
    let call = || {
        let stream = node.for_stream(Brings::Part(RowPart::Document));
        both.wait();
        let served = async {
            let _place = stream.claim_ingest()?;
            is_closed.wait();
            Ok(())
        };
        let answer = runtime.block_on(stream.unless_fenced(served));
        if answer.is_err() {
            is_closed.wait();
        }
        node.lift_ingest_fence(REASON);
        answer
    };
    let (closings, answers) = std::thread::scope(|scope| {
        let closings = scope.spawn(closes);
        let answers: Vec<_> = (0..TURNS).map(|_| call()).collect();
        (closings.join().unwrap(), answers)
    });
    for (closing, answer) in closings.into_iter().zip(answers) {
        match answer {
            Ok(()) => assert_eq!(closing, crate::node::Closing::WaitsForClients),
            Err(refused) => {
                assert_eq!(refused.code(), Code::Unavailable, "{refused}");
                assert!(refused
                    .message()
                    .contains("Nothing of this call was stored"));
            }
        }
    }
}

/// The primary may not have what the stream has brought, and a client that
/// hears no yes sends it there.
#[tokio::test]
async fn a_stream_that_ends_as_its_shard_is_closed_for_clients_gets_no_yes() {
    let (node, _) = node("last-moment");
    for (brings, goes_on) in [
        (Brings::Part(RowPart::Document), false),
        (Brings::Replay(None), true),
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

/// Its rows would be in a shard that is not the real one. An image brings that one.
#[tokio::test(start_paused = true)]
async fn a_stream_ends_when_its_shard_turns_out_to_lack_its_rows() {
    let (node, _) = node("lacks-its-rows");
    for (brings, goes_on) in [
        (Brings::Part(RowPart::Document), false),
        (Brings::Replay(None), false),
        (Brings::Image(None), true),
    ] {
        for is_silent in [false, true] {
            let served = async {
                node.close_for(Some(REASON.to_string()));
                if is_silent && !goes_on {
                    std::future::pending::<()>().await;
                }
                Ok(())
            };
            let stream = node.for_stream(brings);
            let answer = stream.unless_fenced(served);
            let answer = tokio::time::timeout(std::time::Duration::from_secs(1), answer).await;
            let answer = answer.expect("the stream has ended");
            assert_eq!(answer.is_ok(), goes_on, "{answer:?}");
            node.close_for(None);
        }
    }
}
