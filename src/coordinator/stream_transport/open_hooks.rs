//! Test seams in one streaming request, keyed by its request id: a step
//! that runs right after the request reads its shard skip mask, and the
//! shards its stream open then opened.

use std::collections::BTreeMap;
use std::sync::Mutex;

type Step = Box<dyn FnOnce() + Send>;

struct Seam {
    after_mask: Option<Step>,
    opened: Option<Vec<bool>>,
}

static SEAMS: Mutex<BTreeMap<String, Seam>> = Mutex::new(BTreeMap::new());

/// Run `step` right after the request `request_id` reads its skip mask,
/// and record which shards its stream open opens.
pub(crate) fn after_mask(request_id: &str, step: impl FnOnce() + Send + 'static) {
    let seam = Seam {
        after_mask: Some(Box::new(step)),
        opened: None,
    };
    let mut seams = SEAMS.lock().unwrap();
    assert!(
        seams.insert(request_id.to_string(), seam).is_none(),
        "one seam per request id"
    );
}

/// Which shards the stream open of `request_id` opened, if it opened one;
/// clears the seam.
pub(crate) fn opened(request_id: &str) -> Option<Vec<bool>> {
    SEAMS.lock().unwrap().remove(request_id)?.opened
}

pub(crate) fn run_after_mask(request_id: &str) {
    let step = SEAMS
        .lock()
        .unwrap()
        .get_mut(request_id)
        .and_then(|seam| seam.after_mask.take());
    if let Some(step) = step {
        step();
    }
}

pub(super) fn record_opened(request_id: &str, opened: Vec<bool>) {
    if let Some(seam) = SEAMS.lock().unwrap().get_mut(request_id) {
        seam.opened.get_or_insert(opened);
    }
}
