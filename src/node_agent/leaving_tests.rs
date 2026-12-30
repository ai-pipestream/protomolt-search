//! Copies that go while something still works on their files.

use std::os::unix::ffi::OsStrExt;
use std::time::Duration;

use super::moves_tests::{Move, Writes};
use super::placed_tests::eventually;
use super::split::retry_tests::{agent_with, directory, fill};
use super::PlacedShard;
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{
    ExportSnapshotRequest, InstallSnapshotFromRequest, PlacementAction, PlacementActionKind,
};
use crate::snapshot_repository::MANIFEST_FILE;

/// Longer than any round here takes, unless it waits for what the test holds.
const HANG: Duration = Duration::from_secs(60);

fn copy_of(shard_id: &str) -> PlacedShard {
    PlacedShard {
        shard_id: shard_id.into(),
        hash_hi: u64::MAX,
        slot_limit: Some(1 << 20),
        ready: true,
        leads: true,
        open: true,
        ..Default::default()
    }
}

/// `held` stands for a compaction that goes on after its call has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_is_still_worked_on_goes_in_a_later_round() {
    let it = Move::begun("worked-on", Writes::AsRouted).await;
    it.c.set_before_complete(None);
    let held = it.a.served("s0").unwrap().node;
    let placed = it.a.placed("s0").unwrap();
    let place = it.a.shard_dir("s0").unwrap();
    tokio::time::timeout(HANG, it.done()).await.unwrap();

    // The plane counts on nothing here, and nothing here says that files are missing.
    it.a.run_once().await.unwrap();
    it.a.report_all().await.unwrap();
    let plan = it.plan().await;
    let removal = |it: &PlacementAction| it.kind() == PlacementActionKind::DropReplica;
    assert!(plan.actions.iter().any(removal), "{plan:?}");
    // The same if the plane has taken the removal back.
    let mut counts_on_it = plan.clone();
    counts_on_it.actions.clear();
    counts_on_it
        .replicas
        .iter_mut()
        .for_each(|copy| copy.ready = true);
    let failed = it.a.report_closed(&[], &counts_on_it).await;
    assert!(failed.is_empty(), "{failed:?}");
    let plan = it.plan().await;
    assert!(plan.replicas.iter().any(|copy| copy.node_id == "a"));
    assert!(plan.replicas.iter().all(|copy| copy.closed.is_empty()));
    assert!(it.a.is_leaving("s0") && place.exists());
    let refused = it.a.serve_placed(placed).await.unwrap_err();
    assert!(refused.contains("still works on its files"), "{refused}");

    drop(held);
    it.a.run_once().await.unwrap();
    assert!(!it.a.is_leaving("s0") && !place.exists());
    assert!(!it.plan().await.actions.iter().any(removal));
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    it.ended();
}

/// `c` has asked for the last rows of `s0`, so nobody can write to that shard until `c`
/// has them. A copy of `s1` that `c` is to remove meanwhile does not hold that up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_that_waits_does_not_keep_another_shard_closed() {
    let it = Move::begun("removal-waits", Writes::ToTheOldNode).await;
    it.c.set_before_complete(None);
    it.c.run_once().await.unwrap();
    it.a.run_once().await.unwrap();
    let plan = it.plan().await;
    assert_eq!(plan.replicas[0].closed_for, plan.actions[0].action_id);
    it.c.serve_placed(copy_of("s1")).await.unwrap();
    let held = it.c.served("s1").unwrap().node;
    let round = async {
        assert_eq!(it.c.drop_placed("s1").await, Ok(None));
        it.c.run_once().await.unwrap();
    };
    tokio::time::timeout(HANG, round).await.unwrap();
    assert_eq!(it.primary().await, "c");
    assert!(it.c.is_leaving("s1"));
    drop(held);
    it.ended();
}

/// An operator has the copy take an image from a directory that answers late, such as
/// one on another machine, when the node removes the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_image_on_its_way_from_a_directory_does_not_bring_a_removed_copy_back() {
    let dir = directory("leaving-image");
    let agent = agent_with(&dir, "a", "http://127.0.0.1:1", Vec::new());
    let addr = agent.serve_placed(copy_of("r0")).await.unwrap();
    agent.takes_writes_for(&["r0"]);
    fill(&addr).await;
    let place = agent.shard_dir("r0").unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let exported = dir.join("exported");
    let request = ExportSnapshotRequest {
        directory: exported.display().to_string(),
    };
    client.export_snapshot(request).await.unwrap();
    let text = std::fs::read(exported.join(MANIFEST_FILE)).unwrap();

    let image = dir.join("image");
    std::fs::create_dir_all(&image).unwrap();
    let manifest = image.join(MANIFEST_FILE);
    let name = std::ffi::CString::new(manifest.as_os_str().as_bytes()).unwrap();
    // SAFETY: the name is a C string that lives until the call returns.
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let request = InstallSnapshotFromRequest {
        source: Some(Source::Directory(image.display().to_string())),
        ..Default::default()
    };
    let call = tokio::spawn(async move { client.install_snapshot_from(request).await });
    // This opens once the node reads there.
    let pipe = manifest.clone();
    let answers = tokio::task::spawn_blocking(move || std::fs::File::create(pipe).unwrap());
    let mut answers = answers.await.unwrap();
    // The next look at the manifest finds a file.
    let file = dir.join("manifest");
    std::fs::write(&file, &text).unwrap();
    std::fs::rename(&file, &manifest).unwrap();

    assert_eq!(agent.drop_placed("r0").await, Ok(None));
    call.await.unwrap().unwrap_err();
    assert!(agent.is_leaving("r0"));
    std::io::Write::write_all(&mut answers, &text).unwrap();
    drop(answers);
    eventually("the copy goes", || {
        agent.end_leaving().unwrap();
        !agent.is_leaving("r0")
    })
    .await;
    assert!(!place.exists());
    let _ = std::fs::remove_dir_all(&dir);
}
