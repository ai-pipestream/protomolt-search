//! A copy whose primary got another log: it is refused every record from then on, and
//! gets a new image instead of staying as it was, ready with the rows of that day.

use super::closed_tests::over;
use super::empty_start_tests::Pair;
use super::host::node_health;
use super::moves_tests::lose;
use super::split::retry_tests::{
    add_rows, agent_with, directory, empty, filled, install_from, ROWS,
};
use super::NodeAgent;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{CompactShardRequest, FlushRequest, ShardReplicaRole};

/// Each node reports, does what the plan has for it, and reports that.
async fn rounds(nodes: &[&NodeAgent], count: usize) {
    for _ in 0..count {
        for node in nodes {
            node.renew().await.unwrap();
            node.report_all().await.unwrap();
            node.lead_once().await.unwrap();
            let _ = node.run_once().await;
            node.report_all().await.unwrap();
        }
    }
}

/// A client writes a row, and has it flushed.
async fn write(node: &NodeAgent, row: &str) -> Result<(), tonic::Status> {
    let addr = node.shard_addr("s0").unwrap();
    add_rows(&addr, &[row.to_string()]).await?;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    client.flush(FlushRequest {}).await.map(drop)
}

async fn rows_at(node: &NodeAgent) -> u64 {
    let addr = node.shard_addr("s0").unwrap();
    let health = node_health(&addr, Default::default()).await;
    health.unwrap().bm25_docs
}

/// The backup is an image that another server took of the shard, so its log has another
/// name and numbers its records anew, in the same generation. The copy has nothing that
/// the backup lacks, and no log to read the later rows from.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_gets_the_rows_written_after_a_backup_was_put_back() {
    let dir = directory("left-behind-by-a-backup");
    let (node, addr, _) = filled(dir.join("source")).await;
    let mut it = Pair::of(dir.clone(), 2, node, addr.clone(), ROWS).await;
    let (backup, backup_addr, server) = empty(dir.join("backup")).await;
    install_from(&backup_addr, &addr).await;
    let mut client = NodeServiceClient::connect(backup_addr).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    server.abort();
    let _ = server.await;
    drop(backup);
    rounds(&[&it.a, &it.c], 2).await;
    let generation = it.record_of("a").await.generation;
    let shard = it.a.shards().remove("s0").unwrap();
    shard.stop().await;
    let restored = it.starts_again("backup").await;
    std::mem::replace(&mut it.a, restored).stop();
    rounds(&[&it.a], 1).await;
    assert_eq!(it.record_of("a").await.generation, generation);
    for row in ["one", "two", "three"] {
        write(&it.a, row).await.unwrap();
    }
    rounds(&[&it.a, &it.c], 4).await;
    let rows = (rows_at(&it.a).await, rows_at(&it.c).await);
    let plan = it.c.plan().await.unwrap();
    it.end();
    assert_eq!(rows, (ROWS + 3, ROWS + 3));
    assert!(plan.actions.is_empty(), "{:?}", plan.actions);
    assert!(
        plan.refused_actions.is_empty(),
        "{:?}",
        plan.refused_actions
    );
}

/// `c` took over and reports the generation of its image, also after an operator
/// compacted it: the plan can't tell by that number that the copy on `d` reads a log
/// that has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_gets_the_rows_written_after_its_placed_primary_was_compacted() {
    let dir = directory("left-behind-by-a-compaction");
    let (node, addr, _) = empty(dir.join("source")).await;
    let it = Pair::of(dir.clone(), 2, node, addr, 0).await;
    write(&it.a, "first").await.unwrap();
    rounds(&[&it.a, &it.c], 2).await;
    lose(&it.clock, &it.a, &[&it.c]).await;
    let d = agent_with(&dir.join("d"), "d", "http://plane", Vec::new());
    let d = over(it.plane.clone(), d.inner.config.clone());
    d.register().await.unwrap();
    rounds(&[&it.c, &d], 4).await;
    let before = it.record_of("c").await;
    assert_eq!(before.role(), ShardReplicaRole::Primary);
    assert_eq!(rows_at(&d).await, 1);

    let addr = it.c.shard_addr("s0").unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let compact = CompactShardRequest::default();
    client.compact_shard(compact).await.unwrap();
    write(&it.c, "second").await.unwrap();
    rounds(&[&it.c, &d], 4).await;
    assert_eq!(it.record_of("c").await.generation, before.generation);
    let rows = (rows_at(&it.c).await, rows_at(&d).await);
    let plan = it.c.plan().await.unwrap();
    d.stop();
    it.end();
    assert_eq!(rows, (2, 2), "{plan:?}");
    assert!(plan.actions.is_empty(), "{:?}", plan.actions);
}
