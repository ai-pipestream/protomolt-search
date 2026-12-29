//! The memory a coordinator process gives to what its streamed searches hold
//! for the rows they collect: the documents' identities and texts.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tonic::Status;

/// The default limit: 512 MiB, two answers of the largest size.
pub const DEFAULT_RESULT_MEMORY_BYTES: u64 = 2 * crate::MAX_MESSAGE_BYTES as u64;

/// What each search may hold uncounted, so that an ordinary search is answered
/// however much the large ones have taken.
const UNCOUNTED_BYTES: u64 = 1 << 20;

/// The limit that every search of a process draws on. Clones share it.
#[derive(Clone, Debug)]
pub struct ResultMemory(Arc<Usage>);

#[derive(Debug)]
struct Usage {
    limit: u64,
    used: AtomicU64,
}

impl Default for ResultMemory {
    fn default() -> Self {
        Self::new(DEFAULT_RESULT_MEMORY_BYTES)
    }
}

impl ResultMemory {
    pub fn new(limit_bytes: u64) -> Self {
        Self(Arc::new(Usage {
            limit: limit_bytes,
            used: AtomicU64::new(0),
        }))
    }

    /// The bytes the limit allows.
    pub fn limit(&self) -> u64 {
        self.0.limit
    }

    /// The bytes the running searches hold, past what each holds uncounted.
    pub fn used(&self) -> u64 {
        self.0.used.load(Ordering::Relaxed)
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
        let Usage { limit, used } = &*self.memory.0;
        if bytes <= self.counted {
            used.fetch_sub(self.counted - bytes, Ordering::Relaxed);
        } else {
            let more = bytes - self.counted;
            let room = |used: u64| used.checked_add(more).filter(|used| used <= limit);
            let taken = used.fetch_update(Ordering::Relaxed, Ordering::Relaxed, room);
            taken.map_err(|used| {
                Status::resource_exhausted(format!(
                    "the coordinator has no memory for {more} more bytes of document \
                     identities and texts: its searches hold {used} of {limit} bytes \
                     (--result-memory-mib). Ask again later, or for fewer rows"
                ))
            })?;
        }
        self.counted = bytes;
        Ok(())
    }
}

impl Drop for ResultHold {
    fn drop(&mut self) {
        let used = &self.memory.0.used;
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

    #[test]
    fn the_default_has_room_for_the_largest_answer() {
        let memory = ResultMemory::default();
        memory.hold().texts(crate::MAX_MESSAGE_BYTES).unwrap();
    }
}
