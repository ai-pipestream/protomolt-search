//! Streamed scan certificates and identity resolution: every shard runs to
//! its own end, and no request frame ends a scan early.

use super::*;
use pipestream_search::harness::TEST_MODEL;

/// `StreamSearchRequest` field 5 with an empty body. The field is reserved,
/// so it decodes to a request with no payload, and that is what this test
/// sends.
const RESERVED_FIELD_FRAME: [u8; 2] = [0x2A, 0x00];

/// Rows per shard of the two graph shards.
const PER_SHARD: usize = 1200;

/// Start graph shard `shard`: its `PER_SHARD` documents, each with an
/// identity (`planted_identity` on `planted_id`), their vectors from
/// `corpus`, flushed.
async fn start_graph_shard(
    shard: usize,
    corpus: &[f32],
    planted_id: u64,
    planted_identity: &pipestream_search::pb::DocumentIdentity,
) -> (
    String,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    use pipestream_search::harness::serve_node;
    use pipestream_search::node::NodeServiceImpl;
    use pipestream_search::pb::DocumentIdentity;

    let node = NodeServiceImpl::new(
        Some(graph_index()),
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: (shard * PER_SHARD) as u64,
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            ..Default::default()
        },
    );
    let (addr, handle) = serve_node(node).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let (tx, rx) = mpsc::channel(PER_SHARD);
    for i in 0..PER_SHARD {
        let gid = shard * PER_SHARD + i;
        let text = format!("straggler doc {gid}");
        let identity = if gid as u64 == planted_id {
            Some(planted_identity.clone())
        } else {
            Some(DocumentIdentity {
                document_key: format!("doc-{gid:06}").into_bytes(),
                version: 1,
                chunk_ordinal: None,
            })
        };
        tx.send(AddDocumentsRequest {
            text: text.clone(),
            analysis: Some(body_spec()),
            original_source: Some(common::protobuf_source(&text, "src")),
            identity,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    drop(tx);
    client.add_documents(ReceiverStream::new(rx)).await.unwrap();

    let start = shard * PER_SHARD * DIM;
    let end = (shard + 1) * PER_SHARD * DIM;
    pipestream_search::harness::add_vectors(
        &client,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            corpus[start..end].to_vec(),
            DIM as u32,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    (addr, handle)
}

/// An exhaustive `EmbeddedTurboVec` shard sent a frame of the reserved
/// field still scans every block to `StreamEndReason::Exhausted`. Returns
/// the shard's server.
async fn exhaustive_shard_ignores_a_reserved_frame(
    query_vector: &[f32],
) -> tokio::task::JoinHandle<Result<(), tonic::transport::Error>> {
    use pipestream_search::harness::serve_node;
    use pipestream_search::node::NodeServiceImpl;
    use pipestream_search::pb::StreamEndReason;
    use pipestream_search::vector::EMBEDDED_TURBOVEC;
    use prost::Message;

    let tv_vectors = unit_vectors(256, DIM, 0x4A5E_0102);
    let tv_cfg = VectorIndex::fit_backend_config(EMBEDDED_TURBOVEC, DIM, 4, &tv_vectors).unwrap();
    let mut tv_index = VectorIndex::from_backend_config(DIM, &tv_cfg).unwrap();
    tv_index.add(&tv_vectors, DIM).unwrap();
    tv_index.prepare().unwrap();
    let tv_node = NodeServiceImpl::new(
        Some(tv_index),
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            chunk_blocks: 1,
            ..Default::default()
        },
    );
    let (tv_addr, tv_handle) = serve_node(tv_node).await;

    let mut tv_client = NodeServiceClient::connect(tv_addr).await.unwrap();
    let (ftx, frx) = mpsc::channel(4);
    ftx.send(StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(StartStreamSearch {
            vector_field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            request_id: "exhaustive-ignores-finish".into(),
            vector: query_vector.to_vec(),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let reserved = StreamSearchRequest::decode(RESERVED_FIELD_FRAME.as_slice()).unwrap();
    assert_eq!(reserved, StreamSearchRequest::default(), "no payload");
    ftx.send(reserved).await.unwrap();
    let mut fresp = tv_client
        .stream_search(ReceiverStream::new(frx))
        .await
        .unwrap()
        .into_inner();
    let mut tv_summary = None;
    while let Some(frame) = fresp.message().await.unwrap() {
        if let Some(stream_search_response::Payload::Summary(s)) = frame.payload {
            tv_summary = Some(s);
        }
    }
    let tv_summary = tv_summary.expect("exhaustive stream must emit Summary");
    assert!(tv_summary.certified());
    assert_eq!(tv_summary.emitted, 256);
    assert_eq!(tv_summary.end_reason, StreamEndReason::Exhausted as i32);

    tv_handle
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_shard_scans_to_its_own_end_and_the_top_hit_resolves_its_identity() {
    use pipestream_search::coordinator::RequestFilters;
    use pipestream_search::pb::{DocumentIdentity, StreamEndReason};

    let query_vector = unit_vectors(1, DIM, 0x4A5E_0100);
    let mut corpus = unit_vectors(PER_SHARD * 2, DIM, 0x4A5E_0101);
    // Plant the unique global rank-1 hit (exact match = score 1.0) at row 0 of
    // shard 1 (global ID = PER_SHARD).
    corpus[PER_SHARD * DIM..(PER_SHARD + 1) * DIM].copy_from_slice(&query_vector);
    let planted_id = PER_SHARD as u64;
    let planted_identity = DocumentIdentity {
        document_key: vec![0xAB; 32],
        version: 11,
        chunk_ordinal: None,
    };

    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for shard in 0..2usize {
        let (addr, handle) = start_graph_shard(shard, &corpus, planted_id, &planted_identity).await;
        addrs.push(addr);
        handles.push(handle);
    }

    let coordinator = CoordinatorServiceImpl::new(addrs.clone())
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(GENERATION)
        .with_stream_search(true)
        .with_stream_hnsw(true)
        .with_vector_field("vector", TEST_MODEL);

    // 1. Both shards walk until they converge, and the identity exchange
    //    resolves the planted hit.
    let streamed = coordinator
        .fanout_stream_search(
            "certified",
            &query_vector,
            200,
            None,
            &RequestFilters::default(),
        )
        .await
        .unwrap();
    for summary in &streamed.summaries {
        assert!(summary.certified());
        assert_eq!(summary.end_reason, StreamEndReason::WalkConverged as i32);
    }
    assert_eq!(streamed.hits[0].vector_id, planted_id);
    assert_eq!(
        streamed.hits[0].identity.as_ref(),
        Some(&planted_identity),
        "IdentityReady + ResolveStreamIdentities must resolve the #1 hit"
    );

    // 2. The same answer through `Query` on the streaming route.
    let qresp = query(
        &coordinator,
        dense_request(&query_vector, 10, DenseExecutionMode::Balanced),
    )
    .await
    .unwrap();
    assert_eq!(qresp.hits[0].doc_id, planted_id);
    assert_eq!(qresp.hits[0].identity.as_ref(), Some(&planted_identity));

    // 3. An exhaustive `EmbeddedTurboVec` shard that is sent a frame of the
    //    reserved field still scans every block to `StreamEndReason::Exhausted`.
    handles.push(exhaustive_shard_ignores_a_reserved_frame(&query_vector).await);

    for handle in handles {
        handle.abort();
    }
}
