//! The binding and the rows of the vector scan view fixture.

use super::*;
use pipestream_search::harness::TEST_MODEL;

/// The `vector_binding.Named` fixture bound to a 16-dimension test model.
pub(super) fn named_binding() -> MappedVectorBinding {
    pipestream_search::mapped_vector::bind(
        &pipestream_search::mapping::derive_plan(
            include_bytes!("../fixtures/vector-binding/descriptor.bin"),
            "vector_binding.Named",
        )
        .unwrap()
        .vector_binding
        .unwrap(),
        Some(&pipestream_search::pb::VectorEmbedding::dot_product(
            "test-model",
            16,
        )),
    )
    .unwrap()
}

/// Three documents (public, private, public) under parent 42, the first
/// two vectors after the second document and the last two at the end, then
/// row 102 deleted.
pub(super) async fn write_rows(client: &mut NodeServiceClient<Channel>, vectors: &[f32]) {
    for (row, audience) in ["public", "private", "public"].into_iter().enumerate() {
        client
            .add_documents(tokio_stream::iter([AddDocumentsRequest {
                text: "word".into(),
                analysis: Some(body_spec()),
                lineage: Some(DocLineage {
                    parent_id: 42,
                    ..Default::default()
                }),
                facets: vec![FacetValue {
                    field: "audience".into(),
                    value: audience.into(),
                }],
                ..Default::default()
            }]))
            .await
            .unwrap();
        if row == 1 {
            pipestream_search::harness::add_vectors(
                client,
                tokio_stream::iter([AddVectorsRequest::vectors_only(
                    vectors[..32].to_vec(),
                    16,
                    TEST_MODEL,
                )]),
            )
            .await
            .unwrap();
        }
    }
    pipestream_search::harness::add_vectors(
        client,
        tokio_stream::iter([AddVectorsRequest::vectors_only(
            vectors[32..].to_vec(),
            16,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![102],
            ..Default::default()
        })
        .await
        .unwrap();
}
