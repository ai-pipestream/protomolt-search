//! The marker a split leaves on a configured source fences the source's
//! ingest whenever an agent is built over it, not only in the memory of
//! the split that wrote it.

use crate::node::{NodeConfig, NodeServiceImpl};

use super::placed_tests::{agent, data_dir, eventually, free_port_run, place, tcp_free};
use super::state::{SplitChild, SplitState};
use super::ServedShard;

#[test]
fn an_agent_over_a_split_out_source_fences_its_ingest() {
    let dir = data_dir("split-fence");
    let marker = super::state::retired_marker(&dir, "", "s0").unwrap();
    super::state::write_retired_marker(&marker, "split by action 7 into s0-0 and s0-1\n").unwrap();
    let source = NodeServiceImpl::new(None, NodeConfig::default());
    let other = NodeServiceImpl::new(None, NodeConfig::default());
    let configured = vec![
        ServedShard::configured("s0", source.clone(), "http://127.0.0.1:1", None),
        ServedShard::configured("s1", other.clone(), "http://127.0.0.1:2", None),
    ];
    let agent = agent(&dir, free_port_run(), configured);
    assert_eq!(agent.shard_ids(), ["s1"]);
    let reason = source
        .ingest_fence()
        .expect("the split-out source is fenced");
    for named in [
        "\"s0\"",
        "split by action 7 into s0-0 and s0-1",
        "new topology",
    ] {
        assert!(reason.contains(named), "{named:?} in {reason}");
    }
    assert_eq!(other.ingest_fence(), None);
    assert_eq!(super::split_fence(&dir, "", "s1"), Ok(None));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Until the marker is written, the split's own record fences the source:
/// from the split's fence on, and no longer than the split runs.
#[tokio::test]
async fn a_split_fences_its_source_before_the_marker_exists() {
    let dir = data_dir("split-record-fence");
    let split_dir = super::collection_root(&dir, "")
        .unwrap()
        .join(super::state::SPLITS_DIR)
        .join("s0");
    let child = |shard_id: &str| SplitChild {
        shard_id: shard_id.to_string(),
        ..Default::default()
    };
    let mut split = SplitState {
        action_id: 7,
        shard_id: "s0".to_string(),
        children: vec![child("s0-0"), child("s0-1")],
        ..Default::default()
    };
    split.write(&split_dir).unwrap();
    assert_eq!(super::split_fence(&dir, "", "s0"), Ok(None));

    split.fenced = true;
    split.write(&split_dir).unwrap();
    let reason = super::split_fence(&dir, "", "s0").unwrap().unwrap();
    assert!(reason.contains("s0-0 and s0-1"), "{reason}");

    // The plane has not taken the split, so the source stays, fenced.
    let source = NodeServiceImpl::new(None, NodeConfig::default());
    let configured = ServedShard::configured("s0", source.clone(), "http://127.0.0.1:1", None);
    let agent = agent(&dir, free_port_run(), vec![configured]);
    assert!(source.ingest_fence().is_some());
    agent.settle_splits(&Default::default()).await.unwrap();
    assert_eq!(agent.shard_ids(), ["s0"]);

    split.completed = true;
    split.write(&split_dir).unwrap();
    assert_eq!(super::split_fence(&dir, "", "s0"), Ok(None));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A placed source has no marker: it is removed when it retires. One that a
/// split fenced and has not removed yet is fenced before it listens again.
#[tokio::test]
async fn a_placed_source_reopens_fenced() {
    let dir = data_dir("split-fence-placed");
    let base = free_port_run();
    let before = agent(&dir, base, Vec::new());
    assert_eq!(place(&before, "r0").await, Ok(base));
    let split = SplitState {
        shard_id: "r0".to_string(),
        fenced: true,
        ..Default::default()
    };
    split.write(&before.split_dir("r0").unwrap()).unwrap();
    before.stop();
    eventually("the stopped agent's listener closes", || tcp_free(base)).await;
    let after = agent(&dir, base, Vec::new());
    assert_eq!(after.open_placed().await.unwrap(), ["r0"]);
    let node = after.served("r0").unwrap().node;
    assert!(node.ingest_fence().is_some());
    after.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A marker that cannot be read may say anything, so the shard takes no
/// writes: the serving binary does not start over it, and an agent fences it.
#[test]
fn a_marker_that_cannot_be_read_fences_the_source() {
    let dir = data_dir("split-fence-damaged");
    let marker = super::state::retired_marker(&dir, "", "s0").unwrap();
    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
    std::fs::write(&marker, [0xff, 0xfe]).unwrap();
    let error = super::split_fence(&dir, "", "s0").unwrap_err();
    assert!(error.contains("read split marker"), "{error}");
    let source = NodeServiceImpl::new(None, NodeConfig::default());
    let configured = ServedShard::configured("s0", source.clone(), "http://127.0.0.1:1", None);
    let agent = agent(&dir, free_port_run(), vec![configured]);
    assert!(source.ingest_fence().is_some());
    assert!(agent.shard_ids().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}
