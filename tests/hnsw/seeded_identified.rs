//! Shards whose rows carry document identities, and a coordinator that
//! resolves them.

use super::*;

/// Rows of each shard whose rows carry document identities.
pub(crate) const IDENTIFIED: usize = 1_200;

/// The vectors of `rows` of the identified corpus.
pub(crate) fn identified_vectors(rows: &[usize]) -> Vec<f32> {
    let dim = fixtures::DIM;
    let corpus = unit_vectors(IDENTIFIED * 2, dim, 0x05EE_D1D0);
    let vectors = rows
        .iter()
        .flat_map(|gid| &corpus[gid * dim..(gid + 1) * dim]);
    vectors.copied().collect()
}

/// Append the documents `doc-{gid}` of `rows`, at `version`, with `vectors`.
pub(crate) async fn append_identified(addr: &str, rows: &[usize], version: u64, vectors: Vec<f32>) {
    use pipestream_search::pb::DocumentIdentity;
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let docs = rows.iter().map(|gid| {
        let text = format!("seeded doc {gid}");
        AddDocumentsRequest {
            text: text.clone(),
            analysis: Some(body_spec()),
            original_source: Some(common::protobuf_source(&text, "src")),
            identity: Some(DocumentIdentity {
                document_key: format!("doc-{gid:06}").into_bytes(),
                version,
                chunk_ordinal: None,
            }),
            ..Default::default()
        }
    });
    let docs: Vec<AddDocumentsRequest> = docs.collect();
    client
        .add_documents(tokio_stream::iter(docs))
        .await
        .unwrap();
    let vectors = AddVectorsRequest::vectors_only(vectors, fixtures::DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(&client, tokio_stream::iter([vectors]))
        .await
        .unwrap();
}

/// A node holding `rows` of the identified corpus, in that order, from row
/// id `slot_offset`; row `gid` is the document `doc-{gid}`. Its calls go
/// through `faults`.
pub(crate) async fn identified_node(rows: &[usize], slot_offset: usize, faults: Faults) -> String {
    let node = NodeServiceImpl::new(
        Some(fixtures::sparse_graph_index()),
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: slot_offset as u64,
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            ..Default::default()
        },
    );
    let (addr, _) = serve_faulty(node, faults).await;
    append_identified(&addr, rows, 1, identified_vectors(rows)).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    addr
}

/// A coordinator over identified shards that resolves their rows.
pub(crate) fn identified_coordinator(addrs: Vec<String>) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs)
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(fixtures::GENERATION)
        .with_vector_field("vector", TEST_MODEL)
        .with_stream_seed_pass(true)
}

/// Two graph shards whose rows carry document identities, behind a
/// coordinator that resolves them.
pub(crate) async fn identity_fleet() -> CoordinatorServiceImpl {
    let mut addrs = Vec::new();
    for shard in 0..2 {
        let rows: Vec<usize> = (shard * IDENTIFIED..(shard + 1) * IDENTIFIED).collect();
        addrs.push(identified_node(&rows, rows[0], Faults::default()).await);
    }
    identified_coordinator(addrs)
}

/// Every row's identity, by row id.
pub(crate) fn identities(hits: &[ScoredHit]) -> std::collections::BTreeMap<u64, Vec<u8>> {
    hits.iter()
        .map(|hit| {
            let key = hit.identity.as_ref().map(|id| id.document_key.clone());
            (hit.vector_id, key.unwrap_or_default())
        })
        .collect()
}
