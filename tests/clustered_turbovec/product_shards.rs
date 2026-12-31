//! The product shards the clustered backend is searched through.

use super::*;

/// Where the product shards part, on purpose not where the vector shards do.
pub(crate) const PRODUCT_CUTS: [usize; 4] = [0, 129, 520, ROWS];

pub(crate) async fn serve_product_filter_shard(
    (analysis, dir): (&str, &std::path::Path),
    (start, end): (usize, usize),
    vectors: Vec<f32>,
    shift: &[f32],
    scale: &[f32],
) -> (
    String,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let (address, handle) = common::start_empty_node(NodeConfig {
        slot_offset: start as u64,
        index_path: Some(dir.join(format!("from{start}.tv"))),
        analysis_addr: Some(analysis.to_string()),
        facet_fields: vec!["court".to_string()],
        ..pipestream_search::harness::stated_embedding(pipestream_search::harness::TEST_MODEL, DIM)
    })
    .await;
    let mut client = NodeServiceClient::connect(address.clone()).await.unwrap();
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, BITS, shift, scale,
        ))
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        for id in start..end {
            tx.send(AddDocumentsRequest {
                text: format!("opinion {id}"),
                facets: vec![FacetValue {
                    field: "court".to_string(),
                    value: if id.is_multiple_of(2) {
                        "scotus".to_string()
                    } else {
                        "ca5".to_string()
                    },
                }],
                lineage: Some(DocLineage {
                    parent_id: (id / 3) as u64,
                    group_id: (id / 9) as u64,
                    span_start: 0,
                    span_end: 10,
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        }
    });
    client.add_documents(ReceiverStream::new(rx)).await.unwrap();
    pipestream_search::harness::add_vectors(
        &client,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            vectors,
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    (address, handle)
}

pub(crate) fn bitmap(start: usize, end: usize, admitted: impl Fn(usize) -> bool) -> LabelBitmap {
    let label_count = end - start;
    let mut bits = vec![0; label_count.div_ceil(8)];
    for label in start..end {
        if admitted(label) {
            let local = label - start;
            bits[local / 8] |= 1 << (local % 8);
        }
    }
    LabelBitmap {
        base_label: start as u64,
        label_count: label_count as u64,
        bits,
    }
}

/// A coordinator over the product shards at `nodes` that searches their
/// vectors on `backend`.
pub(crate) fn product_coordinator(
    nodes: &[String],
    backend: ClusteredTurboVecBackend,
    built_from: &pipestream_search::pb::BackendRows,
) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(nodes.to_vec()).with_clustered_turbovec(
        backend,
        "vector",
        harness::embedding(harness::TEST_MODEL, DIM),
        built_from.clone(),
    )
}
