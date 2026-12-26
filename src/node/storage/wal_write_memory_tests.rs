//! What counts against the write memory limit while a shard is compacted,
//! and which shard a node at that limit writes out.

use super::*;
use crate::compaction::segment_staging_hook::{self, Point};
use crate::node::write_memory::{Room, UnsealedRows};
use crate::node::WriteMemory;
use crate::pb::CompactShardRequest;

/// What counts against the write memory limit, and what the serving shard's
/// rows outside every segment take.
fn write_memory_of(node: &NodeServiceImpl) -> (u64, u64) {
    (
        node.config.write_memory.usage().unsealed_bytes,
        crate::node::read_shard(&node.state).unsealed_bytes(),
    )
}

/// The rows a compaction holds a copy of count while it holds them, once and
/// no more when the copy takes over from the shard's own, and until its
/// closing flush has written them, whether or not that is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compactions_copy_counts_until_it_is_sealed() {
    tokio::task::spawn_blocking(|| {
        for refused in [false, true] {
            let memory = WriteMemory::with_limit(1 << 30);
            let name = format!("cutover-write-memory-{refused}");
            let (config, node) = loaded_shard(&memory, &name, 4);
            node.flush_index().unwrap();
            assert_eq!(write_memory_of(&node), (0, 0));
            let path = config.index_path.clone().unwrap();
            segment_staging_hook::install_at(Point::LiveWalSyncing, path.clone(), |node| {
                append_rows(node, "late", 8);
                Ok(())
            });
            segment_staging_hook::install_at(Point::CaughtUp, path.clone(), |node| {
                let (count, own) = write_memory_of(node);
                assert!(own > 0 && count > own, "{count} with the copy, {own}");
                Ok(())
            });
            segment_staging_hook::install_at(Point::FlushSynced, path, move |node| {
                let (count, own) = write_memory_of(node);
                assert!(own > 0 && count == own, "{count} of {own}");
                (!refused).then_some(()).ok_or_else(|| "refused".into())
            });
            let compacted = node.compact_shard(&CompactShardRequest::default());
            assert_eq!(compacted.is_err(), refused);
            let (count, own) = write_memory_of(&node);
            assert_eq!((count, own > 0), (own, refused));
            node.flush_index().unwrap();
            assert_eq!(write_memory_of(&node), (0, 0));
            assert_eq!(served_texts(&node).len(), 12);
            drop(node);
            remove_shard(&config);
        }
    })
    .await
    .unwrap();
}

/// A compaction's copy that alone takes a node past its limit refuses no
/// write: the compaction writes it out by itself, and nobody else can.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compactions_copy_refuses_no_write() {
    let memory = WriteMemory::with_limit(1_000);
    let (config, node) = tokio::task::spawn_blocking({
        let memory = memory.clone();
        move || loaded_shard(&memory, "write-memory-copy", 1)
    })
    .await
    .unwrap();
    let copied = |bytes| {
        let mut shadow = crate::node::UnsealedRows::in_shadow();
        shadow.set(&memory, bytes);
        shadow
    };
    let shadow = copied(1_000_000);
    assert_eq!(node.write_room().await.unwrap(), Room::Apply);
    assert_eq!(memory.usage().refused, 0);
    drop(shadow);
    let mut served = copied(1_000_000);
    served.serve();
    assert!(node.write_room().await.is_err());
    drop(served);
    drop(node);
    remove_shard(&config);
}

/// A shard under `memory` with `rows` rows in its tail.
fn loaded_shard(memory: &WriteMemory, name: &str, rows: u64) -> (NodeConfig, NodeServiceImpl) {
    let (mut config, _) = wal_shard(name);
    config.write_memory = memory.clone();
    let node = NodeServiceImpl::new(Some(fresh_index()), config.clone());
    append_rows(&node, "row", rows);
    (config, node)
}

/// Holds a shard's seal lock on its own thread, as a seal does.
struct Sealing {
    done: std::sync::mpsc::Sender<()>,
    holder: std::thread::JoinHandle<()>,
}

impl Sealing {
    fn on(node: &NodeServiceImpl) -> Self {
        let lock = Arc::clone(&node.sealer.seal_lock);
        let (locked, held) = std::sync::mpsc::channel();
        let (done, released) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _seal = lock.lock().unwrap();
            locked.send(()).unwrap();
            let _ = released.recv();
        });
        held.recv().unwrap();
        Self { done, holder }
    }

    fn end(self) {
        self.done.send(()).unwrap();
        self.holder.join().unwrap();
    }
}

/// Vectors that complete a tail past half of the limit wait for a seal under
/// way on their shard and have the tail written out behind it. Without that
/// the rows of one shard could reach the limit in the middle of a block of
/// documents, where nothing can be written out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_tail_waits_for_the_seal_before_it() {
    let apart = WriteMemory::with_limit(u64::MAX);
    let (measured_config, measured) = loaded_shard(&apart, "write-memory-behind-measured", 100);
    let memory = WriteMemory::with_limit(apart.usage().unsealed_bytes * 5 / 4);
    let (config, node) = loaded_shard(&memory, "write-memory-behind", 100);
    let sealing = Sealing::on(&node);
    let landed = tokio::task::spawn_blocking({
        let node = node.clone();
        move || node.config.write_memory.vectors_landed(&node.sealer)
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!landed.is_finished());
    sealing.end();
    landed.await.unwrap();
    assert_eq!(memory.usage().early_seals, 1);
    assert_eq!(write_memory_of(&node), (0, 0));
    drop((node, measured));
    remove_shard(&config);
    remove_shard(&measured_config);
}

/// While the larger of two shards has a seal or a cutover under way, room is
/// made by writing out the other one, ahead of the limit and at it. Waiting
/// for the first would hold up the writes of both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_is_sealing_holds_up_no_other() {
    let apart = WriteMemory::with_limit(u64::MAX);
    let measured = loaded_shard(&apart, "write-memory-measured", 120);
    let larger = apart.usage().unsealed_bytes;
    let beside = loaded_shard(&apart, "write-memory-measured-beside", 100);
    let both = apart.usage().unsealed_bytes;
    // The two together are past half of the first limit, and past the second.
    for (case, limit) in [("ahead", both * 5 / 4), ("at", both * 3 / 4)] {
        let memory = WriteMemory::with_limit(limit);
        let (first_config, first) = loaded_shard(&memory, &format!("first-{case}"), 120);
        let (second_config, second) = loaded_shard(&memory, &format!("second-{case}"), 100);
        assert_eq!(memory.usage().unsealed_bytes, both);
        let sealing = Sealing::on(&first);
        let room = async {
            second.write_room().await.unwrap();
            while memory.usage().early_seals == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        let made = tokio::time::timeout(std::time::Duration::from_secs(30), room).await;
        sealing.end();
        assert!(made.is_ok(), "{case}: {:?}", memory.usage());
        assert_eq!(memory.usage().unsealed_bytes, larger, "{case}");
        drop((first, second));
        remove_shard(&first_config);
        remove_shard(&second_config);
    }
    for (config, node) in [measured, beside] {
        drop(node);
        remove_shard(&config);
    }
}

/// With many shards compacting at once, each writes its copy out only once
/// it is worth a segment: the copies of the others reaching a quarter of the
/// limit makes no shard write out a few rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_small_copy_is_not_written_out_for_the_copies_of_others() {
    let memory = WriteMemory::with_limit(1 << 20);
    let shards: Vec<_> = (0..4)
        .map(|shard| loaded_shard(&memory, &format!("copy-share-{shard}"), 1))
        .collect();
    let node = &shards[0].1;
    let quarter = (1 << 20) / 4;
    let mut others = UnsealedRows::in_shadow();
    others.set(&memory, quarter);
    assert!(!node.copy_is_due(1));
    assert!(!node.copy_is_due(quarter / 4 - 1));
    assert!(node.copy_is_due(quarter / 4));
    others.set(&memory, quarter - 1);
    assert!(!node.copy_is_due(quarter / 4));
    drop(others);
    for (config, node) in shards {
        drop(node);
        remove_shard(&config);
    }
}

/// A compaction that has written its copy out reads the exact vectors of
/// those rows from the segment, and holds them no longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_written_out_copy_reads_its_exact_vectors_from_the_segment() {
    tokio::task::spawn_blocking(|| {
        let memory = WriteMemory::with_limit(1 << 30);
        let (config, node) = loaded_shard(&memory, "copy-exact", 4);
        let mut copy = std::mem::take(&mut *crate::node::write_shard(&node.state));
        let reads_the_segments = |copy: &crate::node::ShardState| {
            let index = copy.index.as_ref().unwrap().as_segmented().unwrap();
            let exact = copy.exact_vectors.as_ref().unwrap();
            assert_eq!(exact.len(), 4);
            exact.matches_segments(index.snapshot())
        };
        assert!(!reads_the_segments(&copy));
        assert!(node.seal_shadow_tail(&mut copy).unwrap());
        assert!(reads_the_segments(&copy));
        drop((copy, node));
        remove_shard(&config);
    })
    .await
    .unwrap();
}
