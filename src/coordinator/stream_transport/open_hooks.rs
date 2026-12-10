//! Test seams in one request, keyed by its request id: a step that runs
//! right before or right after the request's fan-out reads its shard
//! skip mask, or after a pass it dropped; the shards its first fan-out
//! then asked (a stream open, a unary pass or the clustered provider's
//! filter pass); and a unary pass dropped on purpose.

use std::collections::BTreeMap;
use std::sync::Mutex;

type Step = Box<dyn FnOnce() + Send>;

/// Where a request runs its step: right before its reading of the skip
/// mask, right after it, or once a unary vector fan-out has dropped a pass
/// and before it asks again. A point reached again runs no step: a step
/// runs once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Point {
    BeforeMask,
    AfterMask,
    AfterDroppedPass,
}

struct Seam {
    step: Option<(Point, Step)>,
    opened: Option<Vec<bool>>,
    drop_pass: bool,
}

static SEAMS: Mutex<BTreeMap<String, Seam>> = Mutex::new(BTreeMap::new());

/// Run `step` when the request `request_id` reaches `point`, and record
/// which shards its first fan-out asks.
pub(crate) fn at(request_id: &str, point: Point, step: impl FnOnce() + Send + 'static) {
    let seam = Seam {
        step: Some((point, Box::new(step))),
        opened: None,
        drop_pass: false,
    };
    // The guard drops with the statement, so a failed assert below
    // leaves the lock usable for the other tests.
    let fresh = SEAMS
        .lock()
        .unwrap()
        .insert(request_id.to_string(), seam)
        .is_none();
    assert!(fresh, "one seam per request id");
}

/// Which shards the first fan-out of `request_id` asked, if one recorded;
/// clears the seam. Panics if the request never reached the point its
/// step waited at or kept a pass it was to drop, since a step that never
/// ran tests nothing.
pub(crate) fn opened(request_id: &str) -> Option<Vec<bool>> {
    let seam = SEAMS.lock().unwrap().remove(request_id)?;
    if let Some((point, _)) = seam.step {
        panic!("{request_id} never reached {point:?}");
    }
    assert!(!seam.drop_pass, "{request_id} dropped no pass");
    seam.opened
}

/// The request `request_id` is at `point`: run its step if it waits there.
pub(crate) fn reach(request_id: &str, point: Point) {
    let step = SEAMS
        .lock()
        .unwrap()
        .get_mut(request_id)
        .and_then(|seam| seam.step.take_if(|(at, _)| *at == point));
    if let Some((_, step)) = step {
        step();
    }
}

/// Record which shards the request `request_id` asked, if a seam waits
/// on it; the first fan-out to ask is the one recorded.
pub(crate) fn record_opened(request_id: &str, opened: Vec<bool>) {
    if let Some(seam) = SEAMS.lock().unwrap().get_mut(request_id) {
        seam.opened.get_or_insert(opened);
    }
}

/// Have the first pass of the unary vector fan-out of `request_id` dropped
/// before its replies, as a pass that cannot stand is; the fan-out asks
/// again. Needs the request's seam from [`at`].
pub(crate) fn drop_first_pass(request_id: &str) {
    let mut seams = SEAMS.lock().unwrap();
    let seam = seams.get_mut(request_id).expect("a seam set with `at`");
    seam.drop_pass = true;
}

/// Whether the request `request_id` drops the pass it just dispatched;
/// true once at most.
pub(crate) fn drops_pass(request_id: &str) -> bool {
    SEAMS
        .lock()
        .unwrap()
        .get_mut(request_id)
        .is_some_and(|seam| std::mem::take(&mut seam.drop_pass))
}
