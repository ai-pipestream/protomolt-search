//! Which copies take over from a primary that was lost after a compaction.

use super::*;

async fn nothing(_: Arc<Scene>) {}

/// `a` is lost, and the copy of `b` stays one. Returns why.
async fn refusal(scene: &Scene) -> String {
    scene.b.report_all().await.unwrap();
    scene.b_can_take_over().await;
    scene.lose_a().await;
    let plan = scene.plan().await;
    let is_primary = |it: &&ShardReplicaState| it.role() == ShardReplicaRole::Primary;
    let primaries: Vec<_> = plan.replicas.iter().filter(is_primary).collect();
    assert_eq!(primaries.len(), 1);
    assert_eq!(primaries[0].node_id, "a");
    assert_eq!(plan.refused_actions.len(), 1);
    plan.refused_actions[0].reason.clone()
}

/// The compaction left every row where it was, and one was written after it.
#[tokio::test]
async fn a_copy_without_the_rows_after_a_compaction_does_not_take_over() {
    let scene = Scene::new("written-since", nothing).await;
    add(&scene.a_addr, LATER).await;
    scene.a.report_all().await.unwrap();
    let why = refusal(&scene).await;
    assert!(why.contains(" 0 records before its end"), "{why}");
    assert!(!why.contains(" in 0 records after it"), "{why}");
    scene.end();
}

/// The compacted log has rows that the copy had not read when it began.
#[tokio::test]
async fn a_copy_that_was_behind_at_a_compaction_does_not_take_over() {
    let scene = Scene::begun("behind-at-the-end", nothing).await;
    scene.is_copied().await;
    add(&scene.a_addr, LATER).await;
    scene.begin_a_new_log().await;
    let why = refusal(&scene).await;
    assert!(
        why.contains(" of the log before the primary's compaction"),
        "{why}"
    );
    assert!(!why.contains(" 0 records before its end"), "{why}");
    assert!(why.contains(" in 0 records after it"), "{why}");
    scene.end();
}

/// Nothing was written since the copy read the first log to its end, however often
/// that was compacted.
#[tokio::test]
async fn a_complete_copy_takes_over_after_two_compactions_in_a_row() {
    let scene = Scene::begun("compacted-twice", nothing).await;
    scene.is_copied().await;
    scene.compact().await;
    scene.begin_a_new_log().await;
    scene.b.report_all().await.unwrap();
    scene.b_can_take_over().await;
    scene.lose_a().await;
    scene.b_has_taken_over(&FIRST).await;
    scene.end();
}

/// Each compaction names, in the log it writes, the live log up to its end and
/// each log that one had passed through. So the first log is still named after
/// the second compaction, which replaces the note of where the log came from.
#[tokio::test]
async fn a_second_compaction_still_names_the_first_log() {
    let scene = Scene::begun("names-the-first", nothing).await;
    scene.is_copied().await;
    let health = || node_health(&scene.a_addr, Default::default());
    let first = health().await.unwrap();
    scene.compact().await;
    add(&scene.a_addr, LATER).await;
    let second = health().await.unwrap();
    scene.compact().await;
    let third = health().await.unwrap();
    let end = |log: &str| {
        let named = third.wal_took_in.iter().find(|it| it.log_id == log);
        named.map(|it| it.end_clock)
    };
    assert_ne!(first.wal_log_id, second.wal_log_id);
    assert_eq!(end(&first.wal_log_id), Some(first.wal_high_watermark));
    assert_eq!(end(&second.wal_log_id), Some(second.wal_high_watermark));
    scene.end();
}

/// The copy is made from a log that the plane has never heard of, because its
/// node was lost before it could say so.
#[tokio::test]
async fn a_copy_of_a_compacted_log_takes_over_before_the_plane_knows_that_log() {
    let scene = Scene::begun("not-heard-of", nothing).await;
    scene.a.report_all().await.unwrap();
    scene.compact().await;
    scene.b.run_once().await.unwrap();
    scene.b.report_all().await.unwrap();
    let plan = scene.plan().await;
    let log_of = |node_id: &str| {
        let copy = plan.replicas.iter().find(|it| it.node_id == node_id);
        copy.unwrap().log_position.clone().unwrap()
    };
    let (a, b) = (log_of("a"), log_of("b"));
    assert_eq!(b.made_from.unwrap().log_id, a.log_id);
    assert_ne!(b.log_id, a.log_id);
    scene.b_can_take_over().await;
    scene.lose_a().await;
    scene.b_has_taken_over(&FIRST).await;
    scene.end();
}

/// What the source has said about the log before is not true of the next one.
#[tokio::test]
async fn another_image_does_not_keep_the_origin_of_the_last_log() {
    let lost = |scene: Arc<Scene>| async move { scene.stop_a().await };
    let scene = Scene::begun("origin-of-the-last", lost).await;
    scene.a.report_all().await.unwrap();
    scene.compact().await;
    scene.is_copied().await;
    let last = scene.b.placed("s0").unwrap();
    assert!(last.cursor_log_made_from.is_some());
    scene.begin_a_new_log().await;
    scene.b.run_once().await.unwrap_err();
    let placed = scene.b.placed("s0").unwrap();
    assert!(placed.installed && placed.cursor_log != last.cursor_log);
    assert_eq!(placed.cursor_log_made_from, None);
    scene.end();
}

/// The source can be in the next log before it is asked where its log is from.
#[tokio::test]
async fn a_copy_does_not_take_the_origin_of_a_log_that_it_does_not_read() {
    let scene = Scene::begun("origin-of-another", nothing).await;
    scene.is_copied().await;
    let placed = scene.b.placed("s0").unwrap();
    scene.compact().await;
    let source = node_health(&scene.a_addr, Default::default())
        .await
        .unwrap();
    assert!(source.wal_made_from.is_some());
    scene.b.note_origin_of_log("s0", &source).unwrap();
    assert_eq!(scene.b.placed("s0").unwrap(), placed);
    scene.end();
}

/// The copy of `b` came from an image, so its log lacks the rows of that image
/// and its node does not compact it. Its report stays where it has read the log
/// of `a`, and it follows on and takes over with all the rows.
#[tokio::test]
async fn a_copy_from_an_image_is_not_compacted_on_its_node() {
    let scene = Scene::begun("copy-not-compacted", nothing).await;
    scene.is_copied().await;
    let addr = scene.b.served("s0").unwrap().addr;
    let mut copy = NodeServiceClient::connect(addr).await.unwrap();
    let compacted = copy.compact_shard(CompactShardRequest::default()).await;
    let why = compacted.unwrap_err();
    assert_eq!(why.code(), tonic::Code::FailedPrecondition, "{why:?}");
    assert!(why.message().contains("preexisting"), "{why:?}");
    add(&scene.a_addr, LATER).await;
    scene.a.report_all().await.unwrap();
    scene.b.run_once().await.unwrap();
    // a reports again: b may have read a marker that a wrote after its report.
    scene.a.report_all().await.unwrap();
    scene.b.report_all().await.unwrap();
    let plan = scene.plan().await;
    let log_of = |node_id: &str| {
        let copy = plan.replicas.iter().find(|it| it.node_id == node_id);
        copy.unwrap().log_position.clone().unwrap()
    };
    assert_eq!(log_of("b"), log_of("a"));
    scene.b_can_take_over().await;
    scene.lose_a().await;
    let mut texts = [FIRST, LATER].concat();
    texts.sort();
    scene.b_has_taken_over(&texts).await;
    scene.end();
}

/// The copy of `b` came from an image with no rows (all deleted and compacted
/// away on `a`), so its own log has every row and its node compacts it, twice. Its report stays where it has read
/// the log of `a`, and it takes over with all the rows.
#[tokio::test]
async fn a_copy_of_an_empty_shard_compacted_on_its_node_still_takes_over() {
    let scene = Scene::set_up("empty-copy-compacted", nothing, false, 2).await;
    scene.is_copied().await;
    let addr = scene.b.served("s0").unwrap().addr;
    let mut written = Vec::new();
    for texts in [LATER, ["one after", "two after"]] {
        add(&scene.a_addr, texts).await;
        written.extend(texts.map(String::from));
        scene.a.report_all().await.unwrap();
        scene.b.run_once().await.unwrap();
        let mut copy = NodeServiceClient::connect(addr.clone()).await.unwrap();
        copy.compact_shard(CompactShardRequest::default())
            .await
            .unwrap();
        scene.a.report_all().await.unwrap();
        scene.b.report_all().await.unwrap();
        let plan = scene.plan().await;
        let log_of = |node_id: &str| {
            let copy = plan.replicas.iter().find(|it| it.node_id == node_id);
            copy.unwrap().log_position.clone().unwrap()
        };
        // The primary names the log its compacted one was made from, up to the
        // end, in `took_in`; a copy that follows names no other log.
        let (primary, copy) = (log_of("a"), log_of("b"));
        let made_from = primary.made_from.clone().unwrap();
        let names_made_from = |it: &crate::pb::LogEnd| {
            it.log_id == made_from.log_id && Some(it.end_clock) == made_from.end_clock
        };
        assert!(primary.took_in.iter().all(names_made_from), "{primary:?}");
        assert_eq!(copy.took_in, []);
        let without_took_in = crate::pb::LogPosition {
            took_in: Vec::new(),
            ..primary
        };
        assert_eq!(copy, without_took_in);
    }
    scene.b_can_take_over().await;
    scene.lose_a().await;
    let copy = scene.copy().unwrap();
    assert_eq!(copy.fence_of_clients(), None);
    let mut texts: Vec<String> = documents_of(&copy)
        .await
        .into_iter()
        .map(|it| it.text)
        .collect();
    texts.sort();
    written.sort();
    assert_eq!(texts, written);
    scene.b.report_all().await.unwrap();
    let plan = scene.plan().await;
    let b = plan.replicas.iter().find(|it| it.node_id == "b").unwrap();
    assert!(b.ready && b.role() == ShardReplicaRole::Primary, "{plan:?}");
    scene.end();
}

/// `a` leads, `b` and `d` have copies. The node of `d` is away while `a` takes
/// rows and compacts, `times` times, and `b` gets each new image. `d` comes back
/// with its old copy and reports, then `a` reports and is lost: `b`, which has
/// every row, takes over at once.
async fn a_complete_copy_takes_over_from_one_left_behind(times: usize) {
    let tag = format!("left-behind-{times}");
    let scene = Scene::set_up(&tag, nothing, true, 3).await;
    let d = agent_with(&scene.dir.join("d-node"), "d", "http://plane", Vec::new());
    *d.inner.control.lock().unwrap() = Some(ClusterControlClient::new(scene.plane.clone()));
    d.register().await.unwrap();
    for _ in 0..8 {
        scene.a.report_all().await.unwrap();
        let _ = scene.b.run_once().await;
        let _ = d.run_once().await;
    }
    let plan = scene.plan().await;
    assert_eq!(plan.replicas.iter().filter(|it| it.ready).count(), 3);
    lose(&scene.clock, &d, &[&scene.a, &scene.b]).await;
    let rows = [
        ["row one", "row two"],
        ["row three", "row four"],
        ["row five", "row six"],
    ];
    for texts in rows.iter().take(times) {
        add(&scene.a_addr, *texts).await;
        scene.compact().await;
        for _ in 0..4 {
            scene.a.report_all().await.unwrap();
            let _ = scene.b.run_once().await;
        }
        let copied = texts_of(&scene.copy().unwrap()).await;
        assert!(copied.contains(&texts[1].to_string()), "{copied:?}");
    }
    scene.b.report_all().await.unwrap();
    d.register().await.unwrap();
    d.report_all().await.unwrap();
    scene.a.report_all().await.unwrap();
    scene.stop_a().await;
    lose(&scene.clock, &scene.a, &[&scene.b, &d]).await;
    let plan = scene.plan().await;
    let mut primaries = plan
        .replicas
        .iter()
        .filter(|it| it.role() == ShardReplicaRole::Primary);
    let lead = primaries.next().map(|it| it.node_id.clone());
    d.stop();
    scene.end();
    assert_eq!(lead.as_deref(), Some("b"), "{plan:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_copy_takes_over_from_one_left_behind_by_one_compaction() {
    a_complete_copy_takes_over_from_one_left_behind(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_copy_takes_over_from_one_left_behind_by_three_compactions() {
    a_complete_copy_takes_over_from_one_left_behind(3).await;
}
