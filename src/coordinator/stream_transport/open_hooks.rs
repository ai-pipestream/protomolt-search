//! Test seams in one request, keyed by its request id: a step that runs
//! right before or right after the request's fan-out reads its shard
//! skip mask, and the shards its first fan-out then asked (a stream open
//! or the clustered provider's filter pass).

use std::collections::BTreeMap;
use std::sync::Mutex;

type Step = Box<dyn FnOnce() + Send>;

/// Where a request runs its step: right before its reading of the skip
/// mask, or right after it. A retry that reads again reaches the point
/// again, but the step runs once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Point {
    BeforeMask,
    AfterMask,
}

struct Seam {
    step: Option<(Point, Step)>,
    opened: Option<Vec<bool>>,
}

static SEAMS: Mutex<BTreeMap<String, Seam>> = Mutex::new(BTreeMap::new());

/// Run `step` when the request `request_id` reaches `point`, and record
/// which shards its first fan-out asks.
pub(crate) fn at(request_id: &str, point: Point, step: impl FnOnce() + Send + 'static) {
    let seam = Seam {
        step: Some((point, Box::new(step))),
        opened: None,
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
/// step waited at, since a step that never ran tests nothing.
pub(crate) fn opened(request_id: &str) -> Option<Vec<bool>> {
    let seam = SEAMS.lock().unwrap().remove(request_id)?;
    if let Some((point, _)) = seam.step {
        panic!("{request_id} never reached {point:?}");
    }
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
