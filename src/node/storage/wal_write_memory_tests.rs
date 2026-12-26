//! What counts against the write memory limit while a shard is compacted,
//! and which shard a node at that limit writes out.

use super::wal_clock::append_a_document_awaiting_its_vector;
use super::*;
use crate::compaction::segment_staging_hook::{self, Point};
use crate::node::WriteMemory;
use crate::pb::CompactShardRequest;

fn append_the_awaited_vector(node: &NodeServiceImpl) {
    let vector = crate::harness::unit_vectors(1, DIM, 200);
    let batch = crate::pb::AddVectorsRequest::vectors_only(vector, DIM as u32);
    node.apply_batch(batch, None).unwrap();
}

/// What counts against the write memory limit, what the serving shard's rows
/// outside every segment take, and whether some of them are left out.
fn write_memory_of(node: &NodeServiceImpl) -> (u64, u64, bool) {
    let guard = crate::node::read_shard(&node.state);
    (
        node.config.write_memory.usage().unsealed_bytes,
        guard.unsealed_bytes(),
        guard.unsealed.leaves_some_out(),
    )
}

/// Every row outside a segment counts.
fn all_counted(node: &NodeServiceImpl) -> Result<(), String> {
    let (count, held, some_out) = write_memory_of(node);
    (count == held && !some_out)
        .then_some(())
        .ok_or_else(|| format!("{count} bytes counted of {held}, some left out: {some_out}"))
}

/// A shard under its own write memory limit, with four sealed rows and a
/// compaction to come that takes in eight more while it runs.
fn shard_with_rows_to_come(
    name: &str,
    late: impl FnOnce(&NodeServiceImpl) + Send + 'static,
) -> (NodeConfig, NodeServiceImpl) {
    let (mut config, _) = wal_shard(name);
    config.write_memory = crate::node::WriteMemory::with_limit(1 << 30);
    let node = NodeServiceImpl::new(Some(fresh_index()), config.clone());
    flush_rows(&node, "row", 4);
    let path = config.index_path.clone().unwrap();
    segment_staging_hook::install_at(Point::LiveWalSyncing, path.clone(), move |node| {
        append_rows(node, "late", 8);
        late(node);
        Ok(())
    });
    segment_staging_hook::install_at(Point::CaughtUp, path, all_counted);
    (config, node)
}

/// The rows a compaction holds a copy of stay out of the write memory limit
/// until its closing flush has written them. No write can have them sealed
/// sooner, so counting them would stop the writes of every shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_a_compaction_brings_count_once_they_are_sealed() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = shard_with_rows_to_come("cutover-write-memory", |_| {});
        let path = config.index_path.clone().unwrap();
        segment_staging_hook::install_at(Point::FlushSynced, path, |node| {
            let (count, held, some_out) = write_memory_of(node);
            assert!(some_out && held > 0 && count == 0, "{count} of {held}");
            append_rows(node, "after", 2);
            let (after, all, _) = write_memory_of(node);
            assert_eq!(after, all - held, "only what followed the cutover");
            assert!(after > 0);
            Ok(())
        });
        node.compact_shard(&CompactShardRequest::default()).unwrap();
        assert_eq!(served_texts(&node).len(), 14);
        all_counted(&node).unwrap();
        append_rows(&node, "last", 2);
        all_counted(&node).unwrap();
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// With the closing flush refused, nothing is about to write those rows, so
/// they count like any others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_a_compaction_brings_count_when_its_closing_flush_fails() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = shard_with_rows_to_come("cutover-write-memory-refused", |_| {});
        let path = config.index_path.clone().unwrap();
        segment_staging_hook::install_at(Point::FlushSynced, path, |_| Err("refused".into()));
        node.compact_shard(&CompactShardRequest::default())
            .unwrap_err();
        assert!(write_memory_of(&node).0 > 0);
        all_counted(&node).unwrap();
        node.flush_index().unwrap();
        assert_eq!(served_texts(&node).len(), 12);
        all_counted(&node).unwrap();
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A closing flush that finds a document awaiting its vector leaves the rows
/// in place. The vector that completes them has them written out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_a_compaction_brings_are_sealed_once_their_vectors_are_in() {
    let (config, node) = tokio::task::spawn_blocking(|| {
        let late = append_a_document_awaiting_its_vector;
        let (config, node) = shard_with_rows_to_come("cutover-write-memory-awaiting", late);
        node.compact_shard(&CompactShardRequest::default()).unwrap();
        let (count, held, some_out) = write_memory_of(&node);
        assert!(some_out && held > 0 && count == 0, "{count} of {held}");
        append_the_awaited_vector(&node);
        node.config.write_memory.vectors_landed(&node.sealer);
        (config, node)
    })
    .await
    .unwrap();
    let sealed = async {
        while node.sealer.holds_compacted_rows() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(60), sealed).await;
    assert!(waited.is_ok(), "{:?}", write_memory_of(&node));
    all_counted(&node).unwrap();
    assert_eq!(served_texts(&node).len(), 13);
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
    all_counted(&node).unwrap();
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
