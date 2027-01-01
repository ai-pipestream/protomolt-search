//! A compaction of a log that waits for the plane's answer to a first write.

use super::cutover_lock::compact;
use super::publishing::Shard;

/// The plane can keep a quiet report of the log before, which the new log's origin
/// names: a log compacted while it is held takes no record of a client either before
/// the plane has heard of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_log_stays_held_over_a_compaction() {
    tokio::task::spawn_blocking(|| {
        let shard = Shard::with_a_log("held-over");
        let held = |shard: &Shard| {
            let guard = crate::node::read_shard(&shard.node.state);
            guard.wal.as_ref().unwrap().holds_for_the_plane()
        };
        {
            let mut guard = crate::node::write_shard(&shard.node.state);
            guard.wal.as_mut().unwrap().hold_for_the_plane();
        }
        assert!(held(&shard));
        compact(&shard.node).unwrap();
        assert!(held(&shard), "a first write would tell nobody");
        shard.remove();
    })
    .await
    .unwrap();
}
