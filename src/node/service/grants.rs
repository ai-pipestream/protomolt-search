//! Which writes of clients a node takes under a control plane.
//!
//! Another node can have a shard by now of which this one had the primary copy.
//! Only the plane knows. So it names the shards for which a node takes writes with
//! each lease, and a node that is cut off stops when the lease ends. Then the plane
//! can let another copy take over, and no row comes to the old one any more.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use tokio::sync::watch;

use crate::pb::NodeLease;

/// The node counts a lease shorter by this part of it, because its clock and that
/// of the plane do not run at the same rate. A clock that is kept in step gains or
/// loses up to 500 millionths (`adjtimex(2)`), two of them half of this together.
const SHORTER_BY: u32 = 500;

/// A time on a clock that nobody sets, and that goes on while the host sleeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct HostTime(Duration);

impl HostTime {
    #[cfg(unix)]
    pub fn now() -> HostTime {
        // CLOCK_MONOTONIC stands still on Linux while the host sleeps.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        const CLOCK: libc::clockid_t = libc::CLOCK_BOOTTIME;
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        const CLOCK: libc::clockid_t = libc::CLOCK_MONOTONIC;
        let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
        // SAFETY: the pointer is valid for the one `timespec` that the call writes.
        let answer = unsafe { libc::clock_gettime(CLOCK, time.as_mut_ptr()) };
        assert_eq!(answer, 0, "the host has clock {CLOCK}");
        // SAFETY: the call succeeded, so it has written the value.
        let time = unsafe { time.assume_init() };
        HostTime(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
    }

    #[cfg(not(unix))]
    pub fn now() -> HostTime {
        static FIRST: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        HostTime(FIRST.get_or_init(std::time::Instant::now).elapsed())
    }
}

/// What the last lease says of the writes on this node.
struct Held {
    ends: HostTime,
    /// Each shard that takes writes, and whether it does so after the end.
    shards: BTreeMap<String, bool>,
    /// The lease ends once so many more writes were asked about.
    #[cfg(test)]
    looks_left: Option<std::sync::atomic::AtomicU32>,
}

impl Held {
    fn has_ended(&self, now: HostTime) -> bool {
        #[cfg(test)]
        if let Some(left) = &self.looks_left {
            use std::sync::atomic::Ordering::SeqCst;
            let look = left.try_update(SeqCst, SeqCst, |left| left.checked_sub(1));
            return look.is_err();
        }
        self.ends <= now
    }
}

/// How a node tells its control plane about a shard, by its id: a report, which
/// the plane keeps before it answers.
pub type Teller = std::sync::Arc<
    dyn Fn(String) -> std::pin::Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// The calls of a node to its plane about one shard: one at a time, and the writes
/// that waited for one share its failure.
#[derive(Default)]
pub(super) struct Telling {
    /// Held while a call is out.
    pub(super) one: tokio::sync::Mutex<()>,
    /// The calls made so far, and the failure of the last one.
    pub(super) told: std::sync::Mutex<(u64, Option<String>)>,
}

impl Telling {
    /// The calls made so far.
    pub(super) fn calls(&self) -> u64 {
        self.told.lock().expect("told lock poisoned").0
    }

    /// The failure of a call made since `calls`, if the last one failed.
    pub(super) fn failed_since(&self, calls: u64) -> Option<String> {
        let told = self.told.lock().expect("told lock poisoned");
        (told.0 != calls).then(|| told.1.clone()).flatten()
    }

    /// Note a call and how it ended.
    pub(super) fn note(&self, failed: Option<String>) {
        let mut told = self.told.lock().expect("told lock poisoned");
        *told = (told.0 + 1, failed);
    }
}

/// The grants of one agent, for all its shards.
pub struct WriteGrants {
    held: watch::Sender<Option<Held>>,
    /// How the node tells the plane that a log takes records again.
    teller: std::sync::OnceLock<Teller>,
    /// One call at a time per shard to the plane about that.
    telling: std::sync::Mutex<BTreeMap<String, std::sync::Arc<Telling>>>,
    /// The time of a test's node, which goes on only by [`Self::let_pass`].
    #[cfg(test)]
    stands_at: std::sync::Mutex<Option<HostTime>>,
}

impl Default for WriteGrants {
    /// Those of a node that has no lease yet.
    fn default() -> Self {
        WriteGrants {
            held: watch::Sender::new(None),
            teller: std::sync::OnceLock::new(),
            telling: Default::default(),
            #[cfg(test)]
            stands_at: Default::default(),
        }
    }
}

impl WriteGrants {
    /// The time by which the leases end.
    pub fn now(&self) -> HostTime {
        #[cfg(test)]
        if let Some(stands_at) = *self.stands_at.lock().unwrap() {
            return stands_at;
        }
        HostTime::now()
    }

    /// No lease of this node ends because the test's host is slow.
    #[cfg(test)]
    pub(crate) fn stand_still(&self) {
        let now = self.now();
        *self.stands_at.lock().unwrap() = Some(now);
    }

    /// Go by `lease`, for which the node asked at `asked`. Whether this takes
    /// something back, which the plane counts on until it hears that the node
    /// has this lease.
    pub fn go_by(&self, lease: &NodeLease, asked: HostTime) -> bool {
        let length = Duration::from_millis(lease.lease_ms);
        let grants = lease.write_grants.iter();
        let held = Held {
            ends: HostTime(asked.0 + length - length / SHORTER_BY),
            shards: grants
                .map(|it| (it.shard_id.clone(), it.outlasts_lease))
                .collect(),
            #[cfg(test)]
            looks_left: None,
        };
        let before = self.held.send_replace(Some(held));
        let shards = before.map(|it| it.shards).unwrap_or_default();
        let held = self.held.borrow();
        let now = held.as_ref().map(|it| &it.shards);
        shards.iter().any(|(shard_id, outlasts)| {
            let still = now.and_then(|now| now.get(shard_id));
            still.is_none_or(|still| *outlasts && !still)
        })
    }

    /// Tell the plane with `teller` (`Self::tell`). The first one counts.
    pub fn tell_with(&self, teller: Teller) {
        let _ = self.teller.set(teller);
    }

    /// What writes of a shard that come at once hold while one of them tells the
    /// plane.
    pub(super) fn telling(&self, shard_id: &str) -> std::sync::Arc<Telling> {
        let mut telling = self.telling.lock().expect("telling lock poisoned");
        let one = telling.entry(shard_id.to_string()).or_default();
        std::sync::Arc::clone(one)
    }

    /// Report the shard to the plane, and wait until the plane has kept it.
    pub(super) async fn tell(&self, shard_id: &str) -> Result<(), String> {
        let Some(teller) = self.teller.get() else {
            return Err("this node has no way to tell its control plane".into());
        };
        teller(shard_id.to_string()).await
    }

    /// Take no more writes for the shard before another lease says so.
    pub fn give_up(&self, shard_id: &str) {
        self.held.send_if_modified(|held| {
            let held = held.as_mut();
            held.is_some_and(|held| held.shards.remove(shard_id).is_some())
        });
    }

    /// As before the first lease.
    #[cfg(test)]
    pub(crate) fn end(&self) {
        self.held.send_replace(None);
    }

    /// Whether no more than `left` is left of the lease.
    #[cfg(test)]
    pub(crate) fn ends_within(&self, left: Duration) -> bool {
        let latest = HostTime(self.now().0 + left);
        let held = self.held.borrow();
        held.as_ref().is_some_and(|held| held.ends <= latest)
    }

    /// The lease ends once the node has asked about so many more writes.
    #[cfg(test)]
    pub(crate) fn end_after(&self, looks: u32) {
        self.held.send_modify(|held| {
            if let Some(held) = held {
                held.looks_left = Some(looks.into());
            }
        });
    }

    #[cfg(test)]
    pub(crate) fn let_pass(&self, time: Duration) {
        let mut stands_at = self.stands_at.lock().unwrap();
        stands_at.as_mut().expect("a still clock").0 += time;
        drop(stands_at);
        // A write that waits for the end of the lease looks again.
        self.held.send_modify(|_| {});
    }

    /// Whether the node has the right for the shard, and whether that outlasts
    /// the lease.
    pub fn of(&self, shard_id: &str) -> Option<bool> {
        let held = self.held.borrow();
        held.as_ref()?.shards.get(shard_id).copied()
    }

    /// Fail with the reason why the shard takes no write of a client now.
    pub(super) fn check(&self, shard_id: &str) -> Result<(), &'static str> {
        let held = self.held.borrow();
        let Some(held) = held.as_ref() else {
            return Err(
                "this node has no lease from its control plane yet, so another node can have the \
                 shard. Try again once the node is registered",
            );
        };
        match held.shards.get(shard_id) {
            None => Err(
                "the control plane does not name this node for the writes of the shard. Ask it \
                 for the shard's present route, or try again if the shard is new here",
            ),
            Some(false) if held.has_ended(self.now()) => Err(
                "this node has lost its control plane and its lease has ended, so another node \
                 can have the shard. Ask the control plane for the shard's present route, or try \
                 again once the node is back",
            ),
            Some(_) => Ok(()),
        }
    }

    /// Wait until the answer of [`Self::check`] can be another one than now.
    pub(super) fn change(&self) -> impl Future<Output = ()> {
        let mut grants = self.held.subscribe();
        let now = self.now();
        let ends = grants.borrow_and_update().as_ref().map(|held| held.ends);
        let left = ends.and_then(|ends| ends.0.checked_sub(now.0));
        async move {
            let ended = async {
                match left.filter(|left| !left.is_zero()) {
                    Some(left) => tokio::time::sleep(left).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                changed = grants.changed() => {
                    // Without a sender the last answer stands.
                    if changed.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
                () = ended => {}
            }
        }
    }
}
