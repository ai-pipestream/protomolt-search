//! A write stream as the call that its writer names, which ends when the writer says that it
//! is over.

use tonic::metadata::MetadataMap;
use tonic::Status;

use super::fence::Brings;
use super::NodeServiceImpl;
use crate::node::write_shard;
use crate::wal::{CallRows, Known};
use crate::write_calls::{self, OpenWrite};

impl NodeServiceImpl {
    /// This node for the stream with this `metadata`, which brings `brings`. The older calls
    /// of the same writer that are over have ended when this returns.
    pub(in crate::node) async fn for_call(
        &self,
        metadata: &MetadataMap,
        brings: Brings,
    ) -> Result<Self, Status> {
        let write_call = self.open_writes.begin(metadata).await?;
        Ok(Self {
            write_call,
            ..self.for_stream(brings)
        })
    }

    /// The rows that earlier tries of this stream have stored. The log counts the rows that it
    /// gets from now on for this stream.
    pub(super) fn rows_of_earlier_tries(&self) -> Result<CallRows, Status> {
        let name = self.write_call.as_deref().map(OpenWrite::name);
        let mut guard = write_shard(&self.state);
        let Some(wal) = guard.wal.as_mut() else {
            return match name {
                Some(name) if name.first_try != 0 => Err(unknown_rows()),
                _ => Ok(CallRows::default()),
            };
        };
        if matches!(self.stream_brings, Brings::Replay(_)) {
            wal.next_rows_are_replayed();
            return Ok(CallRows::default());
        }
        let stored = match name.map(|name| wal.write_calls().known(name)) {
            None => CallRows::default(),
            Some(Known::Stored(rows)) => rows,
            Some(Known::Over) => return Err(write_calls::over()),
            Some(Known::Unknown) => return Err(unknown_rows()),
        };
        wal.next_rows_are_of(name, stored);
        Ok(stored)
    }

    /// The refusal of the call that this handle serves, once it is over.
    pub(super) async fn end_of_call(&self) -> Status {
        match &self.write_call {
            Some(call) => call.end().await,
            None => std::future::pending().await,
        }
    }
}

fn unknown_rows() -> Status {
    Status::failed_precondition(
        "this stream was sent before, and the shard cannot tell which of its rows it has stored; \
         it has taken nothing of this try",
    )
}
