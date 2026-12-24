//! The constructor for an `AddVectors` batch that carries vectors alone.

impl crate::pb::AddVectorsRequest {
    /// A batch of `vectors` at `dim` dimensions (0 takes the shard's) that
    /// carries the vectors alone: no materialized rows and no source spans.
    /// Spans are not yet required. Once they are, a shard that stores
    /// documents refuses this batch, so the callers of this constructor are
    /// the senders that still have to state spans.
    pub fn vectors_only(vectors: Vec<f32>, dim: u32) -> Self {
        Self {
            materialized_rows: Vec::new(),
            vectors,
            dim,
            source_spans: Vec::new(),
        }
    }
}
