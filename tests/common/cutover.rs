//! A cutover that is ready to go, for a coordinator that does not answer.

use std::path::{Path, PathBuf};

use pipestream_search::config::{ShardMap, ShardMapShard};
use pipestream_search::replication::{atomic_live_cutover, LiveChild, LiveReshardState};

pub struct Cutover {
    state: LiveReshardState,
    state_path: PathBuf,
    map_path: PathBuf,
    map: String,
}

impl Cutover {
    /// One shard goes over to a single child. Nobody listens at either address.
    pub fn prepared_in(dir: &Path, scheme: &str) -> Self {
        let source = format!("{scheme}://127.0.0.1:9");
        let shard = ShardMapShard {
            addr: source.clone(),
            replica: None,
            slot_offset: Some(0),
            slot_limit: None,
            hash_lo: Some(0),
            hash_hi: Some(u64::MAX),
            placement: None,
        };
        let map = ShardMap {
            generation: 1,
            shards: vec![shard],
            placement: None,
            derived: Vec::new(),
        };
        let map = toml::to_string(&map).unwrap();
        let map_path = dir.join("map.toml");
        std::fs::write(&map_path, &map).unwrap();
        let child = LiveChild {
            addr: format!("{scheme}://127.0.0.1:10"),
            replica: None,
            hash_lo: 0,
            hash_hi: u64::MAX,
            slot_offset: 0,
            base_vectors: 0,
            base_document_slots: 0,
            applied_vectors: 0,
            applied_documents: 0,
        };
        let state = LiveReshardState {
            source,
            source_hash_lo: 0,
            source_hash_hi: u64::MAX,
            source_wal_generation: 1,
            source_clock: 0,
            source_slot_offset: Some(0),
            source_log_id: "log".into(),
            old_topology_generation: 1,
            new_topology_generation: 2,
            children: vec![child],
        };
        Self {
            state,
            state_path: dir.join("state.toml"),
            map_path,
            map,
        }
    }

    pub async fn run(&self, coordinator: &str) -> Result<LiveReshardState, String> {
        atomic_live_cutover(coordinator, &self.state, &self.state_path, &self.map_path).await
    }

    pub fn has_kept_the_map(&self) {
        assert_eq!(std::fs::read_to_string(&self.map_path).unwrap(), self.map);
    }
}
