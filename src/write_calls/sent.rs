//! The names of the write calls that this process sends.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use prost::Message;
use tonic::codegen::http::{request::Parts, Uri};
use tonic::metadata::{MetadataMap, MetadataValue};

use super::WRITE_CALL_METADATA;
use crate::pb::node_service_server::SERVICE_NAME;
use crate::pb::WriteCall;

/// The streams that write to a shard, which takes one of them at a time.
const STREAMS: [&str; 3] = ["AddVectors", "AddDocuments", "IngestMapped"];

/// So many calls to one address are named while they wait. The next one names each of them,
/// and a node takes 16 KB of metadata.
const MOST_NAMED: usize = 1_000;

/// This process, as the nodes at one address know it. All its channels to that address share
/// it: a write after the loss of a connection can come from another one. A shard with two
/// addresses takes the calls to them for those of two writers.
pub(crate) struct Writer {
    /// Nothing if the system gives no random bytes. Its calls have no name then.
    id: Option<[u8; 16]>,
    calls: Mutex<Calls>,
}

#[derive(Default)]
struct Calls {
    last: u64,
    open: BTreeSet<u64>,
}

/// A write call that this process waits for. Once it is dropped, the call is over.
pub(crate) struct SentWrite {
    writer: Arc<Writer>,
    number: u64,
}

/// One stream that can go out again when its connection is lost. All calls whose requests have
/// this among their extensions are tries of it. Until it is dropped, the node keeps in mind
/// what the tries have stored.
#[derive(Clone, Default)]
pub(crate) struct Tries(Arc<Mutex<Tried>>);

#[derive(Default)]
struct Tried {
    /// The name of the first one.
    first: Option<WriteCall>,
    sent: Vec<SentWrite>,
}

impl Tries {
    fn tried(&self) -> MutexGuard<'_, Tried> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a try has gone out under a name, so that another one can say what it repeats.
    pub(crate) fn can_repeat(&self) -> bool {
        self.tried().first.is_some()
    }
}

impl Drop for SentWrite {
    fn drop(&mut self) {
        self.writer.calls().open.remove(&self.number);
    }
}

impl Writer {
    pub(crate) fn to(address: &Uri) -> Arc<Self> {
        static WRITERS: LazyLock<Mutex<HashMap<Uri, Arc<Writer>>>> = LazyLock::new(Mutex::default);
        let mut writers = WRITERS.lock().unwrap_or_else(PoisonError::into_inner);
        let writer = writers.entry(address.clone());
        Arc::clone(writer.or_insert_with(|| Arc::new(Self::new())))
    }

    fn new() -> Self {
        let mut id = [0; 16];
        Self {
            id: getrandom::fill(&mut id).is_ok().then_some(id),
            calls: Mutex::default(),
        }
    }

    fn calls(&self) -> MutexGuard<'_, Calls> {
        self.calls.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Names the call with this `head` if it is a stream that writes to a shard.
    pub(crate) fn name(self: &Arc<Self>, head: &mut Parts) -> Option<SentWrite> {
        let (service, method) = head.uri.path().strip_prefix('/')?.split_once('/')?;
        if service != SERVICE_NAME || !STREAMS.contains(&method) {
            return None;
        }
        if head.headers.contains_key(WRITE_CALL_METADATA) {
            // Its caller has named it.
            return None;
        }
        let tries = head.extensions.get::<Tries>().cloned();
        let (name, call) = match &tries {
            Some(tries) => (self.begin_try(&mut tries.tried())?, None),
            None => {
                let (name, call) = self.begin()?;
                (name, Some(call))
            }
        };
        let mut metadata = MetadataMap::new();
        let value = MetadataValue::from_bytes(&name.encode_to_vec());
        metadata.insert_bin(WRITE_CALL_METADATA, value);
        head.headers.extend(metadata.into_headers());
        call
    }

    /// The name of the next try. An earlier one is over then, but its number stays open for
    /// the names of other calls.
    fn begin_try(self: &Arc<Self>, tried: &mut Tried) -> Option<WriteCall> {
        let (mut name, call) = self.begin()?;
        name.still_open
            .retain(|open| tried.sent.iter().all(|sent| sent.number != *open));
        tried.sent.push(call);
        match &tried.first {
            Some(first) => {
                name.first_try = first.number;
                name.open_at_first_try.clone_from(&first.still_open);
            }
            None => tried.first = Some(name.clone()),
        }
        Some(name)
    }

    fn begin(self: &Arc<Self>) -> Option<(WriteCall, SentWrite)> {
        let writer = self.id?.to_vec();
        let mut calls = self.calls();
        if calls.open.len() == MOST_NAMED {
            return None;
        }
        calls.last += 1;
        let number = calls.last;
        let still_open = calls.open.iter().copied().collect();
        calls.open.insert(number);
        let name = WriteCall {
            writer,
            number,
            still_open,
            ..WriteCall::default()
        };
        let writer = Arc::clone(self);
        Some((name, SentWrite { writer, number }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn head(path: &str) -> Parts {
        let request = tonic::codegen::http::Request::post(format!("http://node/{path}"));
        request.body(()).unwrap().into_parts().0
    }

    /// Nothing if the call has no name.
    fn write(writer: &Arc<Writer>) -> Option<(WriteCall, SentWrite)> {
        let mut head = head(&format!("{SERVICE_NAME}/AddDocuments"));
        let call = writer.name(&mut head);
        let metadata = MetadataMap::from_headers(head.headers.clone());
        let name = super::super::name_of(&metadata).unwrap();
        assert_eq!(name.is_some(), call.is_some());
        name.zip(call)
    }

    #[test]
    fn a_call_says_which_older_ones_are_over() {
        let writer = Arc::new(Writer::new());
        let (first, waits) = write(&writer).unwrap();
        let (second, dropped) = write(&writer).unwrap();
        drop(dropped);
        let (third, _waits) = write(&writer).unwrap();
        assert_eq!(
            (&first.writer, &second.writer),
            (&third.writer, &third.writer)
        );
        assert!(!second.says_is_over(first.number) && !third.says_is_over(first.number));
        assert!(third.says_is_over(second.number));
        // What it can't know yet it doesn't say.
        assert!(!first.says_is_over(second.number) && !second.says_is_over(third.number));
        drop(waits);
        assert!(write(&writer).unwrap().0.says_is_over(first.number));
    }

    /// A node refuses a call with more metadata, also one that it could take.
    #[test]
    fn calls_that_pile_up_have_no_name_and_are_no_matter_to_another_node() {
        let [dead, well] =
            ["http://dead", "http://well"].map(|at| Writer::to(&at.parse().unwrap()));
        dead.calls().last = u64::from(u32::MAX);
        let mut waiting = Vec::new();
        while let Some(call) = write(&dead) {
            assert!(call.0.encoded_len() < 8 << 10);
            waiting.push(call);
        }
        assert_eq!(waiting.len(), MOST_NAMED);
        let (name, _) = write(&well).unwrap();
        assert!(name.still_open.is_empty() && name.writer != waiting[0].0.writer);
        waiting.pop();
        let again = Writer::to(&"http://dead".parse().unwrap());
        let (next, _) = write(&again).unwrap();
        assert_eq!(next.writer, waiting[0].0.writer);
        assert_eq!(next.still_open.len(), MOST_NAMED - 1);
    }

    #[test]
    fn a_name_that_the_caller_gave_stays() {
        let writer = Arc::new(Writer::new());
        let mut head = head(&format!("{SERVICE_NAME}/AddDocuments"));
        let _call = writer.name(&mut head).unwrap();
        let headers = head.headers.clone();
        assert!(writer.name(&mut head).is_none());
        assert_eq!(head.headers, headers);
    }

    #[test]
    fn only_streams_that_write_have_a_name() {
        for path in ["NodeService/Health", "CoordinatorService/AddDocuments", ""] {
            let mut head = head(path);
            assert!(Arc::new(Writer::new()).name(&mut head).is_none(), "{path}");
            assert!(head.headers.is_empty());
        }
    }

    #[test]
    fn a_try_says_which_stream_it_repeats() {
        let writer = Arc::new(Writer::new());
        let (_, _other) = write(&writer).unwrap();
        let tries = Tries::default();
        let send = || {
            let mut head = head(&format!("{SERVICE_NAME}/IngestMapped"));
            head.extensions.insert(tries.clone());
            assert!(writer.name(&mut head).is_none(), "the tries keep the call");
            let metadata = MetadataMap::from_headers(head.headers.clone());
            super::super::name_of(&metadata).unwrap().unwrap()
        };
        assert!(!tries.can_repeat());
        let first = send();
        assert_eq!((first.first_try, &first.still_open[..]), (0, &[1][..]));
        assert!(tries.can_repeat());
        let (_, _later) = write(&writer).unwrap();
        for _ in 0..2 {
            let next = send();
            assert_eq!((next.first_try, &next.open_at_first_try[..]), (2, &[1][..]));
            // It ends the tries before it, and nothing else.
            assert_eq!(next.still_open, [1, 3]);
        }
        // Another call leaves them to the shard's memory until the stream is done.
        assert_eq!(write(&writer).unwrap().0.still_open, [1, 2, 3, 4, 5]);
        drop(tries);
        assert_eq!(write(&writer).unwrap().0.still_open, [1, 3]);
    }
}
