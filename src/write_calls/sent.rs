//! The names of the write calls that this process sends.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use prost::Message;
use tonic::codegen::http::{request::Parts, Uri};
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::Status;

use super::WRITE_CALL_METADATA;
use crate::pb::node_service_server::SERVICE_NAME;
use crate::pb::WriteCall;

/// The streams that write to a shard, which takes one of them at a time.
const STREAMS: [&str; 3] = ["AddVectors", "AddDocuments", "IngestMapped"];

/// So many calls to one address have a name while they wait, not counting later tries, which
/// always have one. A later try names all the others, those of its first try once more, and a
/// node takes 16 KB of metadata.
const MOST_NAMED: usize = 500;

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
    /// How many of the open ones repeat no other.
    first_tries: usize,
}

/// A write call that this process waits for. Once it is dropped, the call is over.
pub(crate) struct SentWrite {
    writer: Arc<Writer>,
    number: u64,
    is_first_try: bool,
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
        let mut calls = self.writer.calls();
        calls.open.remove(&self.number);
        calls.first_tries -= usize::from(self.is_first_try);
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

    /// Names the call with this `head` if it is a stream that writes to a shard. An error if it
    /// is a later try and can't say so: the node would store its rows once more.
    pub(crate) fn name(self: &Arc<Self>, head: &mut Parts) -> Result<Option<SentWrite>, Status> {
        let tries = head.extensions.get::<Tries>().cloned();
        let named = if takes_a_name(head) {
            match &tries {
                Some(tries) => self.begin_try(&mut tries.tried()).map(|name| (name, None)),
                None => self.begin(true).map(|(name, call)| (name, Some(call))),
            }
        } else {
            None
        };
        let Some((name, call)) = named else {
            return match tries {
                Some(tries) if tries.can_repeat() => Err(Status::internal(
                    "this write can't be named as one that has gone out before, so it is not sent",
                )),
                _ => Ok(None),
            };
        };
        let mut metadata = MetadataMap::new();
        let value = MetadataValue::from_bytes(&name.encode_to_vec());
        metadata.insert_bin(WRITE_CALL_METADATA, value);
        head.headers.extend(metadata.into_headers());
        Ok(call)
    }

    /// The name of the next try. An earlier one is over then, but its number stays open for
    /// the names of other calls. Nothing if the earlier ones are another writer's, whose
    /// numbers say nothing here.
    fn begin_try(self: &Arc<Self>, tried: &mut Tried) -> Option<WriteCall> {
        let first_writer = tried.first.as_ref().map(|first| &first.writer[..]);
        if first_writer.is_some_and(|first| self.id.is_none_or(|id| first != id)) {
            return None;
        }
        let (mut name, call) = self.begin(tried.first.is_none())?;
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

    fn begin(self: &Arc<Self>, is_first_try: bool) -> Option<(WriteCall, SentWrite)> {
        let writer = self.id?.to_vec();
        let mut calls = self.calls();
        if is_first_try && calls.first_tries >= MOST_NAMED {
            return None;
        }
        calls.first_tries += usize::from(is_first_try);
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
        let call = SentWrite {
            writer,
            number,
            is_first_try,
        };
        Some((name, call))
    }
}

/// Whether the call with this `head` is a stream that writes to a shard, and its caller has
/// not named it.
fn takes_a_name(head: &Parts) -> bool {
    let path = head.uri.path().strip_prefix('/');
    path.and_then(|path| path.split_once('/'))
        .is_some_and(|(service, method)| service == SERVICE_NAME && STREAMS.contains(&method))
        && !head.headers.contains_key(WRITE_CALL_METADATA)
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
        let call = writer.name(&mut head).unwrap();
        let metadata = MetadataMap::from_headers(head.headers.clone());
        let name = super::super::name_of(&metadata).unwrap();
        assert_eq!(name.is_some(), call.is_some());
        name.zip(call)
    }

    /// The name of the next of the `tries`, if it has one.
    fn send(writer: &Arc<Writer>, tries: &Tries) -> Result<Option<WriteCall>, Status> {
        let mut head = head(&format!("{SERVICE_NAME}/IngestMapped"));
        head.extensions.insert(tries.clone());
        let call = writer.name(&mut head)?;
        assert!(call.is_none(), "the tries keep the call");
        super::super::name_of(&MetadataMap::from_headers(head.headers))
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
        let _call = writer.name(&mut head).unwrap().unwrap();
        let headers = head.headers.clone();
        assert!(writer.name(&mut head).unwrap().is_none());
        assert_eq!(head.headers, headers);
    }

    #[test]
    fn only_streams_that_write_have_a_name() {
        for path in ["NodeService/Health", "CoordinatorService/AddDocuments", ""] {
            let mut head = head(path);
            let call = Arc::new(Writer::new()).name(&mut head).unwrap();
            assert!(call.is_none(), "{path}");
            assert!(head.headers.is_empty());
        }
    }

    #[test]
    fn a_try_says_which_stream_it_repeats() {
        let writer = Arc::new(Writer::new());
        let (_, _other) = write(&writer).unwrap();
        let tries = Tries::default();
        let send = || send(&writer, &tries).unwrap().unwrap();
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

    /// All of them can lose one connection together.
    #[test]
    fn a_later_try_has_a_name_however_many_calls_are_open() {
        let writer = Arc::new(Writer::new());
        writer.calls().last = u64::from(u32::MAX);
        let mut streams: Vec<_> = (0..=MOST_NAMED).map(|_| Tries::default()).collect();
        let mut firsts = Vec::new();
        for tries in &streams {
            firsts.extend(send(&writer, tries).unwrap());
        }
        assert_eq!(firsts.len(), MOST_NAMED);
        let without_a_name = streams.pop().unwrap();
        assert!(!without_a_name.can_repeat());
        for (tries, first) in streams.iter().zip(&firsts) {
            let again = send(&writer, tries).unwrap().unwrap();
            assert_eq!(again.first_try, first.number);
            assert!(again.encoded_len() < 8 << 10);
        }
        assert!(write(&writer).is_none(), "a new one has none");
        streams.pop();
        assert!(write(&writer).is_some());
        streams.clear();
        assert!(write(&writer).unwrap().0.still_open.is_empty());
    }

    /// Without a name the shard would store the rows once more.
    #[test]
    fn a_later_try_that_can_t_have_a_name_does_not_go_out() {
        let writer = Arc::new(Writer::new());
        let tries = Tries::default();
        send(&writer, &tries).unwrap().unwrap();
        let without_an_id = Writer {
            id: None,
            calls: Mutex::default(),
        };
        for other in [Writer::new(), without_an_id] {
            let refused = send(&Arc::new(other), &tries).unwrap_err();
            assert!(refused.message().contains("not sent"), "{refused}");
        }
        assert_eq!(send(&writer, &tries).unwrap().unwrap().first_try, 1);
        let nobodys = Tries::default();
        let writer = Arc::new(Writer {
            id: None,
            calls: Mutex::default(),
        });
        assert!(send(&writer, &nobodys).unwrap().is_none());
        assert!(!nobodys.can_repeat());
    }
}
