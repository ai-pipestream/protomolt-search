//! A write stream as the call that its writer names, which ends when the writer says that it
//! is over.

use tonic::metadata::MetadataMap;
use tonic::Status;

use super::fence::Brings;
use super::NodeServiceImpl;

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

    /// The refusal of the call that this handle serves, once it is over.
    pub(super) async fn end_of_call(&self) -> Status {
        match &self.write_call {
            Some(call) => call.end().await,
            None => std::future::pending().await,
        }
    }
}
