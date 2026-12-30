//! What a shard still takes that lacks the rows it should have: only an image.

use super::*;
#[cfg(feature = "net")]
use crate::node::snapshot::has_only_begun;

impl IngestFences {
    /// Refuse all but an image for a shard that lacks the rows it should have. This
    /// also ends a stream that was open before: its rows would be in a shard that is
    /// not the real one.
    pub(super) fn check_as_closed(&self, brings: Brings) -> Result<(), Status> {
        let is_closed = |fence: &&IngestFence| matches!(fence.lets_in, LetsIn::Image);
        match (self.raised.as_ref().filter(is_closed), brings) {
            (None, _) | (_, Brings::Image(_)) => Ok(()),
            (Some(fence), _) => Err(refusal(&fence.reason)),
        }
    }
}

impl NodeServiceImpl {
    /// [`Self::fence_ingest`] for a shard that lacks rows which an image can bring. A
    /// stream that is open ends, too.
    pub(in crate::node::service) fn fence_all_but_images(&self, reason: String) {
        self.raise_fence(reason, LetsIn::Image);
    }

    /// Refuse an image for a closed shard that leads and has taken anything since it
    /// began.
    #[cfg(feature = "net")]
    pub(in crate::node) fn check_no_row_of_clients(
        &self,
        guard: &ShardState,
    ) -> Result<(), Status> {
        let role = self.ingest_fence.borrow().role;
        match role {
            Role::Leads(_) if !has_only_begun(guard) => role.check_image(None),
            _ => Ok(()),
        }
    }
}
