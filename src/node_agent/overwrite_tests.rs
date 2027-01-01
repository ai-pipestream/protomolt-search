//! The last check before an image goes over a copy here: the node turns the image down
//! when the copy can have records that it lacks, whatever the plan says, and no row
//! comes in between the check and the image.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::lead_tests::two_copies;
use super::moves_tests::Move;
use super::split::retry_tests::add_rows;
use super::takeover_tests::texts_at;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{CompactShardRequest, PlacementAction, ShardReplicaState};

/// A copy of `s0` from `a` to `c`, ordered on the plane.
fn copy_from_a(it: &Move) -> PlacementAction {
    it.record_of_the_plane.order_copy("s0", "c")
}

async fn source_a(it: &Move) -> ShardReplicaState {
    let plan = it.plan().await;
    let source = plan.replicas.iter().find(|it| it.node_id == "a");
    source.unwrap().clone()
}

/// `c` followed another node, or its record names none, in a log that `a` does not
/// place behind its own, as a copy does that was made before `a` took over: `c` keeps its rows, and the error
/// names the way out. So it does at the start of such a log, with rows in its files
/// (of an older version, or with a lost state file). Then the same copy as a copy of
/// `a` takes the image.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_in_a_log_the_source_does_not_place_keeps_its_rows() {
    let it = two_copies("overwrite-apart").await;
    let before = it.c.placed("s0").unwrap();
    let (plan, source) = (it.plan().await, source_a(&it).await);
    let node = it.c.served("s0").unwrap().node;
    let installs = it.c.inner.stats.installs.load(Ordering::Relaxed);
    for at_the_start in [false, true] {
        it.c.update_placed("s0", |placed| {
            placed.cursor_log = "a log that the source does not place".into();
            placed.cursor_log_made_from = None;
            placed.cursor_log_earlier.clear();
            // One that followed another node, or names none (a record of a version
            // before it was kept, or a lost one).
            placed.image_of = if at_the_start {
                String::new()
            } else {
                "b".into()
            };
            if at_the_start {
                placed.cursor_clock = 0;
            }
        })
        .unwrap();
        let laid_in =
            it.c.take_image(&copy_from_a(&it), &source, &plan, &node)
                .await;
        let refused = laid_in.expect_err("the image went over the copy");
        assert!(refused.contains("give-up-copy --data-dir="), "{refused}");
        assert!(refused.contains("does not place"), "{refused}");
        let now = it.c.inner.stats.installs.load(Ordering::Relaxed);
        assert_eq!(now, installs, "an image was laid in: {at_the_start}");
    }
    it.c.update_placed("s0", |placed| *placed = before.clone())
        .unwrap();
    let laid_in =
        it.c.take_image(&copy_from_a(&it), &source, &plan, &node)
            .await;
    laid_in.unwrap();
    it.a.stop();
    it.ended();
}

/// A client writes to `c` after the check and before the image goes in: the write is
/// turned down, since `c` follows `a` for the image, so no row of its own is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_row_comes_in_between_the_check_and_the_image() {
    let it = two_copies("overwrite-between").await;
    let (plan, source) = (it.plan().await, source_a(&it).await);
    let c_addr = it.c.shard_addr("s0").unwrap();
    let wrote = Arc::new(std::sync::Mutex::new(None));
    let (addr, said) = (c_addr.clone(), wrote.clone());
    it.c.set_before_install(Some(Arc::new(move || {
        let (addr, said) = (addr.clone(), said.clone());
        Box::pin(async move {
            let written = add_rows(&addr, &["between the check and the image".into()]).await;
            *said.lock().unwrap() = Some(written.is_ok());
        })
    })));
    let node = it.c.served("s0").unwrap().node;
    let laid_in =
        it.c.take_image(&copy_from_a(&it), &source, &plan, &node)
            .await;
    it.c.set_before_install(None);
    let wrote = wrote.lock().unwrap().expect("the hook ran");
    let texts = texts_at(&c_addr).await;
    let kept = texts.iter().any(|it| it.contains("between the check"));
    it.a.stop();
    it.ended();
    assert!(
        !wrote || kept,
        "a row written in between was lost: {laid_in:?}"
    );
}

/// The check after the fetch decides by itself: with no answer of the source before
/// the image (the check before the fetch had none), or one from another log, it
/// turns the image down; with the source's answer in the image's log it lets it in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_check_of_an_image_asks_for_an_answer_in_its_log() {
    use crate::pb::install_snapshot_from_request::Source;
    let it = two_copies("overwrite-image-alone").await;
    let source = source_a(&it).await;
    let node = it.c.served("s0").unwrap().node;
    let request = crate::pb::InstallSnapshotFromRequest {
        source: Some(Source::PeerAddr(source.addr.clone())),
        ..Default::default()
    };
    let image = node.stage_image(request).await.unwrap();
    let live = super::host::node_health(&source.addr, Default::default())
        .await
        .unwrap();
    let elsewhere = crate::pb::HealthResponse {
        wal_log_id: "another log".into(),
        ..live.clone()
    };
    for (live, lets_in) in [
        (None, false),
        (Some(&elsewhere), false),
        (Some(&live), true),
    ] {
        let checked = it.c.lacks_rows_of_image(&node, &image, &source, live).await;
        assert_eq!(checked.is_ok(), lets_in, "{checked:?}");
        if !lets_in {
            assert!(checked.unwrap_err().contains("no answer in the log"));
        }
    }
    image.discard().await;
    it.a.stop();
    it.ended();
}

/// `c` follows `a`, at a record of the identity that `a`'s log wrote under before a
/// restart, past where that identity ended, as when `a` went on from an older image:
/// `c` keeps its rows, though it follows `a`. Compactions of `a` since keep the name
/// of that identity (each new log names those the one before passed through), so the
/// evidence is still there after several.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_past_where_its_source_went_on_keeps_its_rows() {
    for compactions in [0, 3] {
        let it = two_copies(&format!("overwrite-went-on-{compactions}")).await;
        let a = super::lead_tests::started_again(&it, &it.a).await;
        a.register().await.unwrap();
        a.lead_once().await.unwrap();
        let addr = a.shard_addr("s0").unwrap();
        // The first record after the restart goes under a new identity.
        add_rows(&addr, &["after the restart".into()])
            .await
            .unwrap();
        let before_the_restart = super::host::node_health(&addr, Default::default())
            .await
            .unwrap()
            .wal_earlier_logs;
        let Some(before) = before_the_restart.first().cloned() else {
            panic!("no identity before the restart");
        };
        for _ in 0..compactions {
            add_rows(&addr, &["one more".into()]).await.unwrap();
            let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
            client
                .compact_shard(CompactShardRequest::default())
                .await
                .unwrap();
        }
        a.report_all().await.unwrap();
        let live = super::host::node_health(&addr, Default::default())
            .await
            .unwrap();
        if compactions > 0 {
            assert!(live.wal_earlier_logs.is_empty(), "no compaction: {live:?}");
        }
        it.c.update_placed("s0", |placed| {
            placed.cursor_log = before.log_id.clone();
            placed.cursor_clock = before.end_clock + 1;
            placed.cursor_log_made_from = None;
            placed.cursor_log_earlier.clear();
        })
        .unwrap();
        assert!(it.c.placed("s0").unwrap().goes_on_from("a"));
        let source = source_a(&it).await;
        let node = it.c.served("s0").unwrap().node;
        let checked = it.c.lacks_rows_of_source(&node, &source).await;
        let refused = checked.expect_err("the image of a would go over the copy");
        assert!(
            refused.contains("went on from it"),
            "{compactions}: {refused}"
        );
        assert!(refused.contains("give-up-copy --data-dir="), "{refused}");
        a.stop();
        it.ended();
    }
}

/// The rule by itself: a follower in a log that its source's log names, however full
/// that log's lists are, is let through unless the source went on from it before
/// where it stands; in a log no longer named it has to be shown to lack nothing; a
/// copy with no place and no row has nothing to lose.
#[test]
fn a_follower_takes_the_lenient_way_only_in_a_named_log() {
    use crate::pb::{HealthResponse, LogEnd, LogPosition};
    let placed = super::PlacedShard {
        installed: true,
        image_of: "a".into(),
        ..Default::default()
    };
    let end = |log_id: &str, end_clock| LogEnd {
        log_id: log_id.into(),
        end_clock,
    };
    let full = |last: Option<LogEnd>| LogPosition {
        log_id: "now".into(),
        clock: 50,
        earlier: (0..crate::wal::EARLIER_LOGS)
            .map(|at| end(&format!("identity {at}"), 1))
            .chain(last)
            .skip(1)
            .collect(),
        ..Default::default()
    };
    let here = LogPosition {
        log_id: "x".into(),
        clock: 5,
        ..Default::default()
    };
    let rows = HealthResponse {
        document_slots: 3,
        ..Default::default()
    };
    let why = |of_source: &LogPosition, here: Option<LogPosition>, health: &HealthResponse| {
        super::overwrite::why_it_keeps_its_rows(&placed, "a", here, health, of_source)
    };
    assert_eq!(
        why(&full(Some(end("x", 10))), Some(here.clone()), &rows),
        None
    );
    let went_on = why(&full(Some(end("x", 3))), Some(here.clone()), &rows).unwrap();
    assert!(went_on.contains("went on from it"), "{went_on}");
    let unnamed = why(&full(None), Some(here.clone()), &rows).unwrap();
    assert!(unnamed.contains("no longer names"), "{unnamed}");
    let empty = HealthResponse::default();
    assert_eq!(why(&full(None), None, &empty), None);
}

/// A copy that led (a former primary, which has no source it follows) and stands
/// past its source in one log has records the source lacks: it takes the strict
/// way, and an image goes over it only when it lacks nothing.
#[test]
fn a_copy_that_led_past_its_source_keeps_its_rows() {
    use crate::pb::{HealthResponse, LogPosition};
    let placed = super::PlacedShard {
        installed: true,
        leads: true,
        ..Default::default()
    };
    let at = |clock| LogPosition {
        log_id: "x".into(),
        clock,
        ..Default::default()
    };
    let rows = HealthResponse {
        document_slots: 3,
        ..Default::default()
    };
    let why = |of_source: &LogPosition, here: LogPosition| {
        super::overwrite::why_it_keeps_its_rows(&placed, "a", Some(here), &rows, of_source)
    };
    assert!(
        why(&at(15), at(20)).is_some(),
        "an image went over records of its own"
    );
    assert_eq!(why(&at(20), at(15)), None);
}

/// A copy that kept its rows once and then takes an image (after the source's log names
/// it again, or after give-up-copy) drops the mark: it is ready, and no longer reports
/// that it keeps its rows, or the plane would keep giving its place to another node.
#[test]
fn an_image_that_goes_in_clears_the_mark_that_the_copy_keeps_its_rows() {
    let mut placed = super::PlacedShard {
        installed: true,
        keeps_its_rows: "its log is apart from the source's".into(),
        ..Default::default()
    };
    let source = crate::pb::ShardReplicaState {
        node_id: "a".into(),
        ..Default::default()
    };
    let action = crate::pb::PlacementAction {
        target_generation: 2,
        ..Default::default()
    };
    super::image::note_the_image(&mut placed, &source, &action, true, None);
    assert!(placed.keeps_its_rows.is_empty(), "{placed:?}");
    assert!(placed.ready, "{placed:?}");
    // An operator had it lead while the image was on its way: it stays ready.
    super::image::note_the_image(&mut placed, &source, &action, false, None);
    assert!(placed.ready, "{placed:?}");
}
