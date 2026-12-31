//! The constructor for an `AddVectors` batch that carries vectors alone.

impl crate::pb::AddVectorsRequest {
    /// A batch of `vectors` at `dim` dimensions (0 takes the shard's) from
    /// embedding model `model`, carrying the vectors alone: no materialized
    /// rows and no source spans. The receiving node checks `model` against
    /// the embedding its vector field holds. Spans are not yet required.
    /// Once they are, a shard that stores documents refuses this batch, so
    /// the callers of this constructor are the senders that still have to
    /// state spans.
    pub fn vectors_only(vectors: Vec<f32>, dim: u32, model: &str) -> Self {
        Self {
            materialized_rows: Vec::new(),
            vectors,
            dim,
            source_spans: Vec::new(),
            embedding_model: model.to_string(),
            first_row: None,
        }
    }

    /// The same batch, whose first vector belongs to `row`: the first message of
    /// a stream that brings the vectors of documents that are there.
    #[must_use]
    pub fn beside(mut self, row: Option<crate::pb::RowRef>) -> Self {
        self.first_row = row;
        self
    }
}
