//! What court ingest sends with each vector: the span of stored text it was
//! embedded from, and the check that the vectors' model is the one the shard
//! holds.

use super::Provenance;
use crate::pb::{AddVectorsRequest, OffsetSpan};

/// The span of a vector embedded from a chunk's whole text, which is the
/// chunk document's whole stored body: UTF-8 bytes `0..len`. An empty text
/// has no span, and a text past the `u32` offsets has none either.
pub fn whole_body_span(chunk_id: u64, text: &str) -> Result<OffsetSpan, String> {
    if text.is_empty() {
        return Err(format!(
            "chunk {chunk_id} has no text for its vector to cover"
        ));
    }
    let end = u32::try_from(text.len())
        .map_err(|_| format!("chunk {chunk_id} is {} bytes, past u32 offsets", text.len()))?;
    Ok(OffsetSpan { start: 0, end })
}

/// `AddVectors` batches of at most `rows_per_batch` rows, each batch with
/// the spans of its own rows and naming `model`. `vectors` is row-major at
/// `dim`, one span per row.
pub fn vector_batches(
    vectors: &[f32],
    spans: &[OffsetSpan],
    dim: usize,
    rows_per_batch: usize,
    model: &str,
) -> Result<Vec<AddVectorsRequest>, String> {
    if dim == 0 || rows_per_batch == 0 || vectors.len() != spans.len() * dim {
        return Err(format!(
            "{} values at dim {dim} do not make one row per span ({} spans, {rows_per_batch} rows a batch)",
            vectors.len(),
            spans.len()
        ));
    }
    Ok(vectors
        .chunks(rows_per_batch * dim)
        .zip(spans.chunks(rows_per_batch))
        .map(|(values, spans)| AddVectorsRequest {
            vectors: values.to_vec(),
            dim: dim as u32,
            materialized_rows: Vec::new(),
            source_spans: spans.to_vec(),
            embedding_model: model.to_string(),
            first_row: None,
        })
        .collect())
}

/// Refuse vectors whose recorded model is not the one `holder` states. A
/// file with no record is not checked here; the shard's own model check
/// still applies to every query.
pub fn check_model(record: Option<&Provenance>, stated: &str, holder: &str) -> Result<(), String> {
    match record {
        Some(record) if record.model != stated => Err(format!(
            "the embeddings were made by {:?}, but {holder} is bound to {stated:?}",
            record.model
        )),
        _ => Ok(()),
    }
}
