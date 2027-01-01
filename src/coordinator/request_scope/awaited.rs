//! The calls that a run awaits. Those of one fan-out have one deadline, so a copy that is
//! silent at the end of it tells of the others that are: a run that ends with the first of
//! them would otherwise leave each of the rest to a run, and a wait, of its own.

use std::future::Future;
use std::sync::Arc;

use tokio::time::Instant;
use tonic::{Code, Status};

use super::RequestScope;

const POISONED: &str = "awaited calls poisoned";

/// What a copy has failed with when its call's time is over.
type Late = Box<dyn Fn() -> Status + Send>;

/// The calls under way, each under a number of its own.
#[derive(Default)]
pub(super) struct Awaited {
    calls: Vec<(u64, Call)>,
    made: u64,
}

struct Call {
    shard: usize,
    address: String,
    until: Instant,
    late: Late,
}

/// A call under way. One that is dropped once its time is over, without an answer, stays
/// among those awaited: its failure may reach nobody, when that of another ended the run.
pub(in crate::coordinator) struct AwaitedCall {
    scope: Arc<RequestScope>,
    number: u64,
    until: Instant,
}

/// The outcome of `call` until `deadline`, or what `late` says after it. What the copy says
/// itself, if only an error and in the last moment, ends the wait that `awaited` stands for.
pub(in crate::coordinator) async fn awaited_until<T>(
    (deadline, awaited): (Instant, Option<AwaitedCall>),
    call: impl Future<Output = Result<T, Status>>,
    late: impl FnOnce() -> Status,
) -> Result<T, Status> {
    let answer = tokio::time::timeout_at(deadline, call).await;
    if let (Ok(_), Some(awaited)) = (&answer, &awaited) {
        awaited.is_over();
    }
    answer.unwrap_or_else(|_| Err(late()))
}

impl AwaitedCall {
    /// Nobody awaits it any more.
    fn is_over(&self) {
        let mut awaited = self.scope.awaited.lock().expect(POISONED);
        awaited.calls.retain(|call| call.0 != self.number);
    }
}

impl Drop for AwaitedCall {
    fn drop(&mut self) {
        if self.until > Instant::now() {
            self.is_over();
        }
    }
}

impl RequestScope {
    /// The copy of `shard` at `address` is asked, and has failed with `late` when it says
    /// nothing until then.
    pub(in crate::coordinator) fn awaits(
        self: &Arc<Self>,
        (shard, address): (usize, &str),
        until: Instant,
        late: impl Fn() -> Status + Send + 'static,
    ) -> AwaitedCall {
        let mut awaited = self.awaited.lock().expect(POISONED);
        awaited.made += 1;
        let number = awaited.made;
        let call = Call {
            shard,
            address: address.to_string(),
            until,
            late: Box::new(late),
        };
        awaited.calls.push((number, call));
        drop(awaited);
        AwaitedCall {
            scope: Arc::clone(self),
            number,
            until,
        }
    }

    /// A copy failed with `error`, and the copies that did so with it. When its time was
    /// over, so was that of the calls with the same deadline.
    pub(super) fn silent_with(&self, error: &Status) -> Vec<(usize, String, Status)> {
        if error.code() != Code::DeadlineExceeded {
            return Vec::new();
        }
        let now = Instant::now();
        let awaited = self.awaited.lock().expect(POISONED);
        let calls = awaited.calls.iter().map(|call| &call.1);
        let silent = calls.filter(|call| call.until <= now);
        let failed = silent.map(|call| (call.shard, call.address.clone(), (call.late)()));
        failed.collect()
    }
}
