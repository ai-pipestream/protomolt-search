//! The first write of a client to a log that took the shard over waits until the
//! control plane has heard that the log takes records again; the writes after it
//! wait for nothing (`NodeServiceImpl::plane_hears_of_writes`).

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::*;
use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::harness::{stated_embedding, TEST_MODEL};
use crate::link::NodeLink;
use crate::pb::{NodeLease, WriteGrant};
use crate::wal::EarlierLog;
use crate::write_outcome::has_stored_nothing;

/// How the plane answers the reports of the test.
#[derive(Default)]
struct Plane {
    told: AtomicUsize,
    away: AtomicBool,
    /// The calls, answered or not.
    asked: AtomicUsize,
    /// How long it takes to answer past the first 20 ms.
    slower_ms: AtomicU64,
    /// What happens on the node before the next answer arrives.
    before_answer: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

struct Shard {
    dir: PathBuf,
    node: Arc<NodeServiceImpl>,
    plane: Arc<Plane>,
}

impl Shard {
    /// A shard `s0` with a log, under a plane when `under_a_plane`, whose log took
    /// the log of a lost primary in and leads.
    fn taken_over(label: &str, under_a_plane: bool) -> Self {
        let dir = std::env::temp_dir().join(format!("first-write-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let config = NodeConfig {
            index_path: Some(dir.join("shard.tv")),
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            wal: true,
            ..stated_embedding(TEST_MODEL, 16)
        };
        let node = Arc::new(NodeServiceImpl::open(config, None).unwrap());
        let plane = Arc::new(Plane::default());
        if under_a_plane {
            node.go_by_grants("s0", &grants_of(&plane));
        }
        takes_over(&node, "the lost primary's");
        Shard { dir, node, plane }
    }

    async fn write(&self, text: &str) -> Result<(), Status> {
        let document = AddDocumentsRequest {
            text: text.into(),
            analysis: Some(body_spec()),
            ..Default::default()
        };
        let mut link = NodeLink::local(Arc::clone(&self.node));
        let added = link.add_documents(tokio_stream::iter([document]));
        added.await.map(drop)
    }

    fn held(&self) -> bool {
        let shard = read_shard(&self.node.state);
        shard.wal.as_ref().unwrap().holds_for_the_plane()
    }

    fn quiet_since(&self) -> Option<u64> {
        read_shard(&self.node.state)
            .wal
            .as_ref()
            .unwrap()
            .quiet_since()
    }

    fn documents(&self) -> u64 {
        read_shard(&self.node.state).vector_and_document_slots().1
    }

    fn told(&self) -> usize {
        self.plane.told.load(Ordering::SeqCst)
    }
}

/// `node` follows, takes the log `lost` in, and leads.
fn takes_over(node: &NodeServiceImpl, lost: &str) {
    node.follow_a_primary(None);
    let lost = EarlierLog {
        log_id: lost.into(),
        end_clock: 0,
    };
    let mut guard = write_shard(&node.state);
    guard.wal.as_mut().unwrap().takes_in(vec![lost]).unwrap();
    drop(guard);
    node.lead();
}

impl Drop for Shard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Grants for `s0` that tell `plane`, which takes 20 ms to answer.
fn grants_of(plane: &Arc<Plane>) -> Arc<WriteGrants> {
    let grants = Arc::new(WriteGrants::default());
    let lease = NodeLease {
        lease_ms: 3_600_000,
        write_grants: vec![WriteGrant {
            shard_id: "s0".into(),
            outlasts_lease: false,
        }],
        ..Default::default()
    };
    grants.go_by(&lease, HostTime::now());
    let plane = Arc::clone(plane);
    grants.tell_with(Arc::new(move |shard_id| {
        let plane = Arc::clone(&plane);
        Box::pin(async move {
            assert_eq!(shard_id, "s0");
            plane.asked.fetch_add(1, Ordering::SeqCst);
            let slower = plane.slower_ms.load(Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20 + slower)).await;
            let before_answer = plane.before_answer.lock().unwrap().take();
            if let Some(happens) = before_answer {
                happens();
            }
            if plane.away.load(Ordering::SeqCst) {
                return Err("the plane is away".to_string());
            }
            plane.told.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }));
    grants
}

/// Four first writes at once share one report; the writes after them find no
/// hold and report nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_writes_at_once_share_one_report_and_later_ones_wait_for_nothing() {
    let shard = Arc::new(Shard::taken_over("at-once", true));
    assert!(shard.held());
    assert_eq!(shard.quiet_since(), Some(0));
    let started = Instant::now();
    // One ingest stream at a time goes in, so the first writes meet where each
    // write route asks first.
    let writes = (0..4).map(|_| {
        let shard = Arc::clone(&shard);
        tokio::spawn(async move { shard.node.tell_before_a_write().await })
    });
    for write in writes.collect::<Vec<_>>() {
        write.await.unwrap().unwrap();
    }
    shard.write("the first").await.unwrap();
    let first = started.elapsed();
    assert_eq!(shard.told(), 1);
    assert!(!shard.held());
    assert_eq!(shard.quiet_since(), None);
    let started = Instant::now();
    for it in 0..20 {
        shard.write(&format!("later {it}")).await.unwrap();
    }
    let later = started.elapsed() / 20;
    assert_eq!(shard.told(), 1, "a later write told the plane");
    assert_eq!(shard.documents(), 21);
    eprintln!("first writes at once: {first:?}; each later write: {later:?}");
}

/// A plane that does not answer: the write is refused, nothing is stored, and
/// the client may try again; the quiet stays ended, so no later report says it.
/// Once the plane answers, the write goes in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plane_that_does_not_answer_refuses_the_write_with_nothing_stored() {
    let shard = Shard::taken_over("away", true);
    shard.plane.away.store(true, Ordering::SeqCst);
    let refused = shard.write("refused").await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
    assert!(has_stored_nothing(&refused), "{refused}");
    assert_eq!(shard.documents(), 0);
    assert!(shard.held());
    assert_eq!(shard.quiet_since(), None);
    shard.plane.away.store(false, Ordering::SeqCst);
    shard.write("taken").await.unwrap();
    assert_eq!((shard.told(), shard.documents()), (1, 1));
}

/// A write that the shard's fence refuses anyway tells the plane nothing, and
/// the log stays quiet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_the_fence_refuses_tells_nobody() {
    let shard = Shard::taken_over("fenced", true);
    shard.node.follow_a_primary(None);
    let refused = shard.write("refused").await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    assert_eq!(shard.told(), 0);
    assert_eq!(shard.quiet_since(), Some(0));
}

/// A shard under no plane was reported to nobody: its log is never held, and
/// its first write asks nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_under_no_plane_is_never_held() {
    let shard = Shard::taken_over("no-plane", false);
    assert!(!shard.held());
    shard.write("taken").await.unwrap();
    assert_eq!((shard.told(), shard.documents()), (0, 1));
}

/// A plane that accepts the call and answers nothing for a long time: first writes
/// that come at once share the one failure, and none of them makes a call of its
/// own after it, so the clients hear in about the time of one call, not four.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_writes_to_a_silent_plane_share_one_failure() {
    let shard = Arc::new(Shard::taken_over("silent", true));
    shard.plane.away.store(true, Ordering::SeqCst);
    shard.plane.slower_ms.store(600, Ordering::SeqCst);
    let started = Instant::now();
    let writes = (0..4).map(|_| {
        let shard = Arc::clone(&shard);
        tokio::spawn(async move { shard.node.tell_before_a_write().await })
    });
    for write in writes.collect::<Vec<_>>() {
        let refused = write.await.unwrap().unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
        assert!(has_stored_nothing(&refused), "{refused}");
    }
    let took = started.elapsed();
    assert_eq!(shard.plane.asked.load(Ordering::SeqCst), 1);
    assert!(took < Duration::from_millis(1_200), "{took:?}");
    assert!(shard.held());
    // The next write after the failure asks again.
    shard.plane.away.store(false, Ordering::SeqCst);
    shard.plane.slower_ms.store(0, Ordering::SeqCst);
    shard.write("taken").await.unwrap();
    assert_eq!((shard.told(), shard.documents()), (1, 1));
}

/// The node loses the lead and takes the shard over again while the plane answers
/// the first write: the answer was of the log before, so it lifts nothing, the
/// write is refused with nothing stored, and the next one tells the plane again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_lifts_no_newer_hold() {
    let shard = Shard::taken_over("late", true);
    let node = Arc::clone(&shard.node);
    let again = Box::new(move || takes_over(&node, "the next lost primary's"));
    *shard.plane.before_answer.lock().unwrap() = Some(again);
    let refused = shard.write("refused").await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
    assert!(has_stored_nothing(&refused), "{refused}");
    assert!(
        shard.held(),
        "the answer of the log before lifted the new hold"
    );
    assert_eq!(shard.documents(), 0);
    shard.write("taken").await.unwrap();
    assert_eq!((shard.told(), shard.documents()), (2, 1));
}

/// A shard that follows a primary again takes that primary's records: the hold of
/// its takeover is gone, and a takeover later sets a new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_that_follows_again_is_not_held() {
    let shard = Shard::taken_over("follows-again", true);
    assert!(shard.held());
    shard.node.follow_a_primary(None);
    assert!(!shard.held());
    takes_over(&shard.node, "the next lost primary's");
    assert!(shard.held());
}
