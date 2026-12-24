//! The constructor for an `AddVectors` batch that carries vectors alone.

impl crate::pb::AddVectorsRequest {
    /// A batch of `vectors` at `dim` dimensions (0 takes the shard's) that
    /// carries the vectors alone: no materialized rows and no other
    /// per-vector data.
    pub fn vectors_only(vectors: Vec<f32>, dim: u32) -> Self {
        Self {
            materialized_rows: Vec::new(),
            vectors,
            dim,
        }
    }
}
