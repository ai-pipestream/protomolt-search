//! Starting one demo shard: its analysis, documents and vectors.

use super::*;

/// Start shard `shard`: calibrated, holding its slice of the demo documents
/// with their lineage, facets, year, filing date and citation count, and
/// their vectors. Returns its address.
pub(super) async fn start_shard(
    shard: usize,
    analysis: &str,
    docs: &[Doc],
    vectors: &[f32],
    shift: &[f32],
    scale: &[f32],
) -> Result<String, Box<dyn std::error::Error>> {
    let (addr, _handle) = start_empty_node(NodeConfig {
        vector_embedding: Some(pipestream_search::harness::embedding(DEMO_MODEL, DIM)),
        slot_offset: (shard * SHARD_DOCS) as u64,
        analysis_addr: Some(analysis.to_string()),
        integer_fields: vec!["year".into(), "filed".into()],
        facet_fields: vec!["court".into(), "topic".into()],
        numeric_fields: vec!["citations".into()],
        sentence_fields: vec!["body".into()],
        position_fields: vec!["body".into()],
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr.clone()).await?;
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, shift, scale,
        ))
        .await?;
    let start = shard * SHARD_DOCS;
    let (tx, rx) = mpsc::channel(SHARD_DOCS);
    for doc in &docs[start..start + SHARD_DOCS] {
        tx.send(AddDocumentsRequest {
            text: doc.text.clone(),
            lineage: Some(DocLineage {
                parent_id: doc.parent,
                group_id: doc.parent,
                ..Default::default()
            }),
            facets: vec![
                FacetValue {
                    field: "court".into(),
                    value: doc.court.into(),
                },
                FacetValue {
                    field: "topic".into(),
                    value: doc.topic.into(),
                },
            ],
            integers: vec![IntegerValue {
                field: "year".into(),
                value: doc.year,
            }],
            timestamps: vec![TimestampValue {
                field: "filed".into(),
                value: Some(prost_types::Timestamp {
                    seconds: doc.filed_seconds,
                    nanos: 0,
                }),
            }],
            numerics: vec![NumericValue {
                field: "citations".into(),
                value: doc.citations,
            }],
            ..Default::default()
        })
        .await?;
    }
    drop(tx);
    client.add_documents(ReceiverStream::new(rx)).await?;
    let (vtx, vrx) = mpsc::channel(1);
    vtx.send(AddVectorsRequest::vectors_only(
        vectors[start * DIM..(start + SHARD_DOCS) * DIM].to_vec(),
        DIM as u32,
        DEMO_MODEL,
    ))
    .await?;
    drop(vtx);
    pipestream_search::harness::add_vectors(&client, ReceiverStream::new(vrx)).await?;
    Ok(addr)
}
