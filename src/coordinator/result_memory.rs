//! The memory a coordinator process gives to what its streamed searches hold
//! for the rows they collect: the documents' identities and texts.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use tonic::Status;

/// The default limit: 512 MiB, two answers of the largest size.
pub const DEFAULT_RESULT_MEMORY_BYTES: u64 = 2 * crate::MAX_MESSAGE_BYTES as u64;

/// What each search may hold uncounted, so that an ordinary search is answered
/// however much the large ones have taken.
const UNCOUNTED_BYTES: u64 = 1 << 20;

/// The limit that every search of a process draws on. Clones share it.
#[derive(Clone, Debug)]
pub struct ResultMemory {
    usage: Arc<Usage>,
    /// Whose memory it is, for the caller who is refused.
    holder: &'static str,
}

#[derive(Debug)]
struct Usage {
    limit: u64,
    used: AtomicU64,
    refused: AtomicU64,
}

/// The live limits of this process, for [`ResultMemory::process_use`].
static LIVE: Mutex<Vec<Weak<Usage>>> = Mutex::new(Vec::new());

/// What the searches of a process hold for their rows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResultMemoryUse {
    pub limit_bytes: u64,
    /// Bytes held, past what each search holds uncounted.
    pub used_bytes: u64,
    /// Searches refused for want of room.
    pub refused: u64,
}

impl Default for ResultMemory {
    fn default() -> Self {
        Self::new(DEFAULT_RESULT_MEMORY_BYTES)
    }
}

impl ResultMemory {
    pub fn new(limit_bytes: u64) -> Self {
        let usage = Arc::new(Usage {
            limit: limit_bytes,
            used: AtomicU64::new(0),
            refused: AtomicU64::new(0),
        });
        let mut live = LIVE.lock().unwrap_or_else(PoisonError::into_inner);
        live.retain(|other| other.strong_count() > 0);
        live.push(Arc::downgrade(&usage));
        Self {
            usage,
            holder: "the coordinator",
        }
    }

    /// The same limit, in a relay: a refusal passes through the coordinator
    /// above it, whose own limit is another one.
    pub(crate) fn of_a_relay(&self) -> Self {
        Self {
            holder: "the relay",
            ..self.clone()
        }
    }

    /// The uses of every live limit in the process together.
    pub fn process_use() -> ResultMemoryUse {
        let live = LIVE.lock().unwrap_or_else(PoisonError::into_inner);
        let mut total = ResultMemoryUse::default();
        for one in live.iter().filter_map(Weak::upgrade) {
            total.limit_bytes = total.limit_bytes.saturating_add(one.limit);
            total.used_bytes += one.used.load(Ordering::Relaxed);
            total.refused += one.refused.load(Ordering::Relaxed);
        }
        total
    }

    /// The bytes the limit allows.
    pub fn limit(&self) -> u64 {
        self.usage.limit
    }

    /// The bytes the running searches hold, past what each holds uncounted.
    pub fn used(&self) -> u64 {
        self.usage.used.load(Ordering::Relaxed)
    }

    /// A hold on no bytes.
    pub(crate) fn hold(&self) -> ResultHold {
        ResultHold {
            memory: self.clone(),
            identities: 0,
            texts: 0,
            counted: 0,
        }
    }
}

/// What one search holds. Dropping it gives the bytes back.
#[derive(Debug)]
pub(crate) struct ResultHold {
    memory: ResultMemory,
    identities: u64,
    texts: u64,
    counted: u64,
}

impl ResultHold {
    /// The search holds `bytes` of identities now, or is refused because the
    /// limit has no room for them.
    pub(crate) fn identities(&mut self, bytes: usize) -> Result<(), Status> {
        self.identities = bytes as u64;
        self.count()
    }

    /// As [`Self::identities`], for the rows a shard resolves after its scan.
    pub(crate) fn texts(&mut self, bytes: usize) -> Result<(), Status> {
        self.texts = bytes as u64;
        self.count()
    }

    /// Everything held so far, for whoever holds it from now on.
    pub(crate) fn take(&mut self) -> Self {
        std::mem::replace(self, self.memory.hold())
    }

    fn count(&mut self) -> Result<(), Status> {
        let bytes = (self.identities + self.texts).saturating_sub(UNCOUNTED_BYTES);
        let Usage {
            limit,
            used,
            refused,
        } = &*self.memory.usage;
        if bytes <= self.counted {
            used.fetch_sub(self.counted - bytes, Ordering::Relaxed);
        } else {
            let more = bytes - self.counted;
            let room = |used: u64| used.checked_add(more).filter(|used| used <= limit);
            let taken = used.fetch_update(Ordering::Relaxed, Ordering::Relaxed, room);
            taken.map_err(|used| {
                refused.fetch_add(1, Ordering::Relaxed);
                let holder = self.memory.holder;
                Status::resource_exhausted(format!(
                    "{holder} has no memory for {more} more bytes of document \
                     identities and texts: its searches hold {used} of {limit} bytes \
                     (its --result-memory-mib, or result_memory_bytes of an embedded engine). \
                     Ask again later, or for fewer rows"
                ))
            })?;
        }
        self.counted = bytes;
        Ok(())
    }
}

impl Drop for ResultHold {
    fn drop(&mut self) {
        let used = &self.memory.usage.used;
        used.fetch_sub(self.counted, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1 << 20;

    #[test]
    fn searches_share_one_limit_and_give_back_what_they_held() {
        let memory = ResultMemory::new(4 * MIB as u64);
        let (mut first, mut second) = (memory.hold(), memory.clone().hold());
        first.identities(MIB).unwrap();
        first.texts(3 * MIB).unwrap();
        assert_eq!(memory.used(), 3 * MIB as u64);
        second.identities(2 * MIB).unwrap();
        let refused = second.texts(1).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::ResourceExhausted);
        assert!(refused.message().contains("--result-memory-mib"));
        assert_eq!(memory.used(), 4 * MIB as u64, "a refusal takes nothing");
        // Beside the limits of the tests that run meanwhile.
        let all = ResultMemory::process_use();
        assert!(all.limit_bytes >= 4 * MIB as u64 && all.used_bytes >= 4 * MIB as u64);
        assert!(all.refused >= 1);
        // A small search is answered all the same.
        memory.hold().identities(MIB).unwrap();
        first.texts(MIB).unwrap();
        second.texts(2 * MIB).unwrap();
        let taken = first.take();
        drop(first);
        assert_eq!(memory.used(), 4 * MIB as u64);
        drop(taken);
        assert_eq!(memory.used(), 3 * MIB as u64);
        drop(second);
        assert_eq!(memory.used(), 0);
    }

    /// The bytes go back with the answer, though a task that still closes a
    /// stream keeps the request's scope.
    #[tokio::test]
    async fn an_answered_request_holds_nothing() {
        let memory = ResultMemory::new(4 * MIB as u64);
        let coordinator = crate::coordinator::CoordinatorServiceImpl::new(vec!["unused".into()]);
        let request = coordinator.serve_request(Default::default(), None, async |entered| {
            let scope = Arc::clone(entered.request_scope.as_ref().unwrap());
            let mut hold = memory.hold();
            hold.texts(3 * MIB)?;
            scope.hold_results(hold);
            assert_eq!(memory.used(), 2 * MIB as u64);
            Ok(scope)
        });
        let _still_closing = request.await.unwrap();
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn the_listed_setting_is_the_limit_in_use() {
        let coordinator = crate::coordinator::CoordinatorServiceImpl::new(vec!["unused".into()])
            .with_result_memory(ResultMemory::new(12_345));
        let listed = coordinator.knobs.list().knobs;
        let mut listed = listed.iter().filter(|k| k.name == "result_memory_bytes");
        assert_eq!(listed.next().unwrap().value, "12345");
    }

    #[test]
    fn the_default_has_room_for_the_largest_answer() {
        let memory = ResultMemory::default();
        memory.hold().texts(crate::MAX_MESSAGE_BYTES).unwrap();
    }
}
