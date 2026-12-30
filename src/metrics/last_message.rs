//! Which message of a response stream is its last.

use crate::pb;

/// A message of a response stream. A client that has the last one has the whole
/// answer, and may let go of the stream before the stream itself ends: its task
/// still has to close. Such a request counts as finished and not as cancelled.
pub trait StreamMessage {
    /// Whether nothing follows this message. A stream that goes on until its
    /// client leaves, or that ends without saying so, has none.
    fn is_last(&self) -> bool {
        false
    }
}

impl StreamMessage for pb::SearchShardResponse {
    fn is_last(&self) -> bool {
        use pb::search_shard_response::Payload;
        matches!(self.payload, Some(Payload::Done(_)))
    }
}

impl StreamMessage for pb::StreamSearchResponse {
    fn is_last(&self) -> bool {
        use pb::stream_search_response::Payload;
        matches!(
            self.payload,
            Some(Payload::Summary(_) | Payload::Identities(_))
        )
    }
}

impl StreamMessage for pb::Bm25QueryStreamResponse {
    fn is_last(&self) -> bool {
        use pb::bm25_query_stream_response::Payload;
        matches!(self.payload, Some(Payload::Completion(_)))
    }
}

impl StreamMessage for pb::QueryStreamResponse {
    fn is_last(&self) -> bool {
        use pb::query_stream_response::Payload;
        matches!(self.payload, Some(Payload::Completion(_)))
    }
}

impl StreamMessage for pb::ReadWalResponse {}
impl StreamMessage for pb::SnapshotChunk {}
impl StreamMessage for pb::MetricsSnapshot {}

/// The seam's own tests count: 0 is the last.
#[cfg(test)]
impl StreamMessage for u32 {
    fn is_last(&self) -> bool {
        *self == 0
    }
}
