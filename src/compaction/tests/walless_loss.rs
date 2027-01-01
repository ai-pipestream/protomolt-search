use super::walless_fixture::{compact_by_num, walless_fixture};
use super::*;
use crate::pb::wal::{wal_record, FlushMarker};

/// A compaction that was made while the shard had no log gives its rows other numbers, and
/// the numbers in the lost log then mean other rows. Without one the claim is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_lost_before_a_walless_compaction_is_not_claimed() {
    for is_compacted in [false, true] {
        let (index_path, node) = walless_fixture("lost-log", 120);
        if is_compacted {
            compact_by_num(&node).await.unwrap();
        }
        let config = NodeConfig {
            wal: true,
            ..node.config.clone()
        };
        let logs = wal::wal_dir(&index_path);
        let mut lost = {
            let guard = crate::node::read_shard(&node.state);
            let manifest = crate::node::wal_manifest(guard.index.as_ref(), &config, 0, (0, 0));
            WalWriter::create(&logs, manifest).unwrap()
        };
        drop(node);
        let marker = FlushMarker { sealed_rows: 0 };
        lost.append(wal_record::Op::Flush(marker)).unwrap();
        lost.flush().unwrap();
        let (folder, log_id) = (lost.dir().to_path_buf(), lost.log_id().to_string());
        drop(lost);
        std::fs::rename(&folder, folder.with_extension("broken")).unwrap();

        let node = NodeServiceImpl::open(config, None).unwrap();
        {
            let guard = crate::node::read_shard(&node.state);
            let log = guard.wal.as_ref().unwrap();
            let is_claimed = log.took_in().iter().any(|it| it.log_id == log_id);
            assert_eq!(is_claimed, !is_compacted);
            let loss = log.manifest().after_loss.clone().unwrap();
            assert_eq!(loss.is_whole, !is_compacted);
        }
        drop(node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    }
}
