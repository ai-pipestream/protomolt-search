//! The names of the write calls that this process sends.

use std::collections::BTreeSet;
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use prost::Message;
use tonic::codegen::http::request::Parts;
use tonic::metadata::{MetadataMap, MetadataValue};

use super::WRITE_CALL_METADATA;
use crate::pb::node_service_server::SERVICE_NAME;
use crate::pb::WriteCall;

/// The streams that write to a shard, which takes one of them at a time.
const STREAMS: [&str; 3] = ["AddVectors", "AddDocuments", "IngestMapped"];

/// This process, as a node knows it. All its channels share it: a write after the loss of a
/// connection can come from another one.
static WRITER: LazyLock<Writer> = LazyLock::new(Writer::new);

struct Writer {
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
    writer: &'static Writer,
    number: u64,
}

impl Drop for SentWrite {
    fn drop(&mut self) {
        self.writer.calls().open.remove(&self.number);
    }
}

/// Names the call with this `head` if it is a stream that writes to a shard.
pub(crate) fn sent(head: &mut Parts) -> Option<SentWrite> {
    let (service, method) = head.uri.path().strip_prefix('/')?.split_once('/')?;
    if service != SERVICE_NAME || !STREAMS.contains(&method) {
        return None;
    }
    if head.headers.contains_key(WRITE_CALL_METADATA) {
        // Its caller has named it.
        return None;
    }
    let (name, call) = WRITER.begin()?;
    let mut metadata = MetadataMap::new();
    let value = MetadataValue::from_bytes(&name.encode_to_vec());
    metadata.insert_bin(WRITE_CALL_METADATA, value);
    head.headers.extend(metadata.into_headers());
    Some(call)
}

impl Writer {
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

    fn begin(&'static self) -> Option<(WriteCall, SentWrite)> {
        let writer = self.id?.to_vec();
        let mut calls = self.calls();
        calls.last += 1;
        let number = calls.last;
        let still_open = calls.open.iter().copied().collect();
        calls.open.insert(number);
        let name = WriteCall {
            writer,
            number,
            still_open,
        };
        Some((
            name,
            SentWrite {
                writer: self,
                number,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write() -> (WriteCall, SentWrite) {
        let uri = format!("http://node/{SERVICE_NAME}/AddDocuments");
        let request = tonic::codegen::http::Request::post(uri).body(()).unwrap();
        let mut head = request.into_parts().0;
        let call = sent(&mut head).unwrap();
        let metadata = MetadataMap::from_headers(head.headers.clone());
        assert!(sent(&mut head).is_none(), "it has a name");
        (super::super::name_of(&metadata).unwrap().unwrap(), call)
    }

    #[test]
    fn a_call_says_which_older_ones_are_over() {
        let (first, waits) = write();
        let (second, dropped) = write();
        drop(dropped);
        let (third, _waits) = write();
        assert_eq!(
            (&first.writer, &second.writer),
            (&third.writer, &third.writer)
        );
        assert!(!second.says_is_over(&first) && !third.says_is_over(&first));
        assert!(third.says_is_over(&second));
        // What it can't know yet it doesn't say.
        assert!(!first.says_is_over(&second) && !second.says_is_over(&third));
        drop(waits);
        assert!(write().0.says_is_over(&first));
    }

    #[test]
    fn only_streams_that_write_have_a_name() {
        for path in ["NodeService/Health", "CoordinatorService/AddDocuments", ""] {
            let uri = format!("http://node/{path}");
            let request = tonic::codegen::http::Request::post(uri).body(()).unwrap();
            let mut head = request.into_parts().0;
            assert!(sent(&mut head).is_none(), "{path}");
            assert!(head.headers.is_empty());
        }
    }
}
