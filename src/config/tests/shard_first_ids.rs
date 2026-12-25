//! The first id of a shard in a shard map file.

use crate::config::{load_shard_map, ShardMap};
use crate::coordinator::{check_shard_map, shard_map_routes};

/// The shard map in a file of `text`.
fn map(stem: &str, text: &str) -> ShardMap {
    let path = super::temp_file(stem, text);
    let map = load_shard_map(&path).unwrap();
    let _ = std::fs::remove_file(&path);
    map
}

#[test]
fn an_entry_without_a_first_id_is_not_one_that_starts_at_zero() {
    let stem = "pipestream_search_first_ids";
    let written = "[[shards]]\naddr = \"host-a:50051\"\nslot_offset = 0\n\n\
                   [[shards]]\naddr = \"host-b:50051\"\n";
    let read = map(stem, written);
    let written_back = map(stem, &toml::to_string(&read).unwrap());
    for map in [read, written_back] {
        let routes = shard_map_routes(&map).unwrap();
        let first_ids: Vec<Option<u64>> = routes.iter().map(|route| route.slot_offset).collect();
        assert_eq!(first_ids, [Some(0), None]);
        check_shard_map(&map).unwrap();
    }
}

#[test]
fn an_end_of_the_ids_without_their_start_is_refused() {
    let map = map(
        "pipestream_search_limit_alone",
        "[[shards]]\naddr = \"host-a:50051\"\nslot_limit = 100\n",
    );
    assert_eq!(
        check_shard_map(&map).unwrap_err(),
        "shard map entry 0 (host-a:50051) states slot_limit 100 without the slot_offset its ids \
         start at"
    );
}
