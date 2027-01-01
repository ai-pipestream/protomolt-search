//! A copy whose primary got another log: it is refused every record from then on, and
//! gets a new image instead of staying as it was, ready with the rows of that day.

use super::closed_tests::over;
use super::empty_start_tests::Pair;
use super::host::node_health;
use super::moves_tests::lose;
use super::replaced_generation_tests::copy_dir;
use super::split::retry_tests::{
    add_rows, agent_with, directory, empty, filled, install_from, ROWS,
};
use super::NodeAgent;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::PlacementActionKind::CopyReplica;
use crate::pb::{
    CompactShardRequest, DeleteDocumentsRequest, FlushRequest, ForcePromoteReplicaRequest,
    ShardReplicaRole,
};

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
    goes_down(&it).await;
    comes_back_on(&mut it, "backup").await;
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

/// Copy the files of the shard `from` in `dir` to those of a shard `to`.
fn copy_shard(dir: &std::path::Path, from: &str, to: &str) {
    for it in std::fs::read_dir(dir).unwrap() {
        let it = it.unwrap();
        let name = it.file_name().into_string().unwrap();
        let Some(rest) = name.strip_prefix(from) else {
            continue;
        };
        let to = dir.join(format!("{to}{rest}"));
        match it.file_type().unwrap().is_dir() {
            true => copy_dir(&it.path(), &to),
            false => drop(std::fs::copy(it.path(), to).unwrap()),
        }
    }
}

async fn goes_down(it: &Pair) {
    let shard = it.a.shards().remove("s0").unwrap();
    shard.stop().await;
}

/// `a`, which went down, is back on the files `index`.
async fn comes_back_on(it: &mut Pair, index: &str) {
    let back = it.starts_again(index).await;
    std::mem::replace(&mut it.a, back).stop();
}

/// The shard of `a` is backed up as files. It goes on, two of its rows are deleted by
/// mistake, which `c` follows, and the backup is put back.
async fn with_a_backup_put_back(tag: &str) -> Pair {
    let dir = directory(tag);
    let (node, addr, _) = filled(dir.join("source")).await;
    let mut it = Pair::of(dir.clone(), 2, node, addr, ROWS).await;
    goes_down(&it).await;
    copy_shard(&dir, "source", "backup");
    comes_back_on(&mut it, "source").await;
    let addr = it.a.shard_addr("s0").unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let request = DeleteDocumentsRequest {
        doc_ids: vec![0, 1],
        ..Default::default()
    };
    client.delete_documents(request).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    rounds(&[&it.a, &it.c], 3).await;
    let of_c = it.record_of("c").await;
    assert!(of_c.ready && of_c.tombstones == 2, "{of_c:?}");
    assert_ne!(it.c.plan().await.unwrap().topology[0].replica, "");
    goes_down(&it).await;
    comes_back_on(&mut it, "backup").await;
    it
}

/// The plan names the copy of `c`, sends it neither a search nor an image, and keeps it as
/// one that can take over.
async fn assert_c_is_named(it: &Pair) {
    let plan = it.c.plan().await.unwrap();
    assert_eq!(plan.topology[0].replica, "", "{plan:?}");
    // The compaction that the two deleted rows called for can still be listed.
    let mut copies = plan.actions.iter().filter(|it| it.kind() == CopyReplica);
    assert_eq!(copies.next(), None);
    let mut refused = plan.refused_actions.iter();
    let names_c = refused.any(|it| it.reason.contains("on node \"c\" can't follow"));
    assert!(names_c, "{:?}", plan.refused_actions);
    let of_c = it.record_of("c").await;
    assert!(of_c.ready && !of_c.keeps_its_rows, "{of_c:?}");
}

/// Nobody writes after the backup is back: the log of `a` ends before where `c` stands,
/// which lacks the two rows. A search that `c` answered would lack them too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_past_a_backup_gets_no_search_before_anything_is_written() {
    let it = with_a_backup_put_back("left-behind-past-a-backup").await;
    rounds(&[&it.a, &it.c], 4).await;
    assert_eq!(it.record_of("a").await.tombstones, 0);
    assert_c_is_named(&it).await;

    // A free node gets the copy, with the two rows.
    let d = agent_with(&it.dir.join("d"), "d", "http://plane", Vec::new());
    let d = over(it.plane.clone(), d.inner.config.clone());
    d.register().await.unwrap();
    rounds(&[&it.a, &it.c, &d], 4).await;
    let plan = it.c.plan().await.unwrap();
    let of_d = it.record_of("d").await;
    d.stop();
    it.end();
    assert_eq!((of_d.rows, of_d.tombstones), (ROWS, 0), "{of_d:?}");
    assert_eq!(plan.topology[0].replica, of_d.addr);
}

/// The log of `a` goes on from the backup, and that of `c` from a later place in the same
/// log, so neither names the other. The records of `c` are its own then: when `a` is lost,
/// an operator can still choose it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_with_records_that_a_backup_lacks_can_be_forced_to_lead() {
    let it = with_a_backup_put_back("left-behind-with-its-own").await;
    write(&it.a, "after the backup").await.unwrap();
    rounds(&[&it.a, &it.c], 4).await;
    assert_c_is_named(&it).await;

    lose(&it.clock, &it.a, &[&it.c]).await;
    let request = ForcePromoteReplicaRequest {
        shard_id: "s0".into(),
        node_id: "c".into(),
        accept_record_loss: true,
        ..Default::default()
    };
    let mut control = it.c.control().await.unwrap();
    control.force_promote_replica(request).await.unwrap();
    rounds(&[&it.c], 2).await;
    let of_c = it.record_of("c").await;
    let took = write(&it.c, "after the backup").await;
    it.end();
    assert_eq!(of_c.role(), ShardReplicaRole::Primary);
    assert_eq!((of_c.rows, of_c.tombstones), (ROWS, 2), "{of_c:?}");
    took.unwrap();
}
