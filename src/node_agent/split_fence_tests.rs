//! The marker a split leaves on a configured source fences the source's
//! ingest whenever an agent is built over it, not only in the memory of
//! the split that wrote it.

use crate::node::{NodeConfig, NodeServiceImpl};

use super::placed_tests::{agent, data_dir, free_port_run};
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
