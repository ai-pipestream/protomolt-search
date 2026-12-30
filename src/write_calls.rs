//! Which calls that write are over, as their sender says in the metadata of the next one.
//!
//! A shard takes one stream of writes at a time. When the connection of a writer dies
//! without a word, the writer finds out and dials again, but the node still has the old call,
//! which keeps every other one out. Nothing on the connection tells the node soon and for
//! sure that the writer is gone. The writer knows which of its calls are over, and says so.

use std::sync::{Arc, Mutex, PoisonError, Weak};

use prost::Message;
use tokio::sync::watch;
use tonic::metadata::MetadataMap;
use tonic::Status;

use crate::pb::WriteCall;

#[cfg(feature = "net")]
mod sent;
#[cfg(feature = "net")]
pub(crate) use sent::sent;

/// Binary metadata entry with the [`WriteCall`] that a call is.
pub const WRITE_CALL_METADATA: &str = "x-protomolt-write-call-bin";

impl WriteCall {
    /// Whether its sender says that it no longer waits for `other`, a call of the same one.
    fn says_is_over(&self, other: &Self) -> bool {
        other.number <= self.number && !self.still_open.contains(&other.number)
    }
}

/// The write calls of a node that have a name.
#[derive(Clone, Default)]
pub(crate) struct OpenWrites(Arc<Mutex<Vec<Weak<OpenWrite>>>>);

/// A write call with a name. It is gone once nothing holds it any more, so whatever works for
/// the call has to: what it has begun to store is stored then.
pub(crate) struct OpenWrite {
    name: WriteCall,
    is_over: watch::Sender<bool>,
}

impl OpenWrites {
    /// Begins the call with this `metadata`. The older ones of its sender that the sender says
    /// are over end first, and all that they still store is stored when this returns.
    pub(crate) async fn begin(
        &self,
        metadata: &MetadataMap,
    ) -> Result<Option<Arc<OpenWrite>>, Status> {
        let Some(name) = name_of(metadata)? else {
            return Ok(None);
        };
        let (call, older) = self.enter(name)?;
        for mut older in older {
            // It says nothing any more, so an error is its end.
            while older.changed().await.is_ok() {}
        }
        Ok(Some(call))
    }

    fn enter(&self, name: WriteCall) -> Result<Entered, Status> {
        let mut open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        open.retain(|call| call.strong_count() > 0);
        let of_sender: Vec<_> = open
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|call| call.name.writer == name.writer)
            .collect();
        let is_later = |call: &&Arc<OpenWrite>| call.name.number > name.number;
        if of_sender
            .iter()
            .filter(is_later)
            .any(|call| call.name.says_is_over(&name))
        {
            // It was on its way for longer than the one after it.
            return Err(over());
        }
        let older = of_sender
            .iter()
            .filter(|call| name.says_is_over(&call.name))
            .map(|call| {
                call.is_over.send_replace(true);
                call.is_over.subscribe()
            })
            .collect();
        let call = Arc::new(OpenWrite {
            name,
            is_over: watch::Sender::new(false),
        });
        open.push(Arc::downgrade(&call));
        Ok((call, older))
    }
}

type Entered = (Arc<OpenWrite>, Vec<watch::Receiver<bool>>);

impl OpenWrite {
    /// The refusal of this call, once its sender says that it is over.
    pub(crate) async fn end(&self) -> Status {
        let mut is_over = self.is_over.subscribe();
        let ended = is_over.wait_for(|is_over| *is_over).await;
        ended.expect("this call has the sender");
        over()
    }
}

fn over() -> Status {
    Status::aborted("the writer has begun another call and says that this one is over")
}

fn name_of(metadata: &MetadataMap) -> Result<Option<WriteCall>, Status> {
    let malformed = |why: &str| {
        Status::invalid_argument(format!(
            "metadata {WRITE_CALL_METADATA} names no write call: {why}"
        ))
    };
    let Some(value) = metadata.get_bin(WRITE_CALL_METADATA) else {
        return Ok(None);
    };
    let bytes = value
        .to_bytes()
        .map_err(|error| malformed(&error.to_string()))?;
    let name = WriteCall::decode(bytes).map_err(|error| malformed(&error.to_string()))?;
    if name.writer.len() != 16 {
        return Err(malformed("the writer is not 16 bytes"));
    }
    Ok(Some(name))
}

#[cfg(test)]
#[path = "write_calls_tests.rs"]
mod tests;
