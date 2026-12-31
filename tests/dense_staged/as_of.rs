//! Staged selection of the rows a version names, while more are written.

use super::*;
use pipestream_search::harness::embedded_backend_request;
use pipestream_search::link::NodeLink;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    search_shard_response, DeleteDocumentsRequest, TermStatsRequest, TermStatsResponse,
};

async fn version(client: &mut NodeLink) -> TermStatsResponse {
    let request = TermStatsRequest {
        version_only: true,
        ..Default::default()
    };
    client.term_stats(request).await.unwrap().into_inner()
}

/// The staged selection's rows and score bits, best first. A shard that
/// cannot select in stages refuses the request, so an answer is a staged one.
async fn select(
    client: &mut NodeLink,
    named: &TermStatsResponse,
    vector: &[f32],
    k: u32,
) -> Result<Vec<(u64, u32)>, tonic::Status> {
    let start = StartShardSearch {
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: vector.to_vec(),
        k,
        staged_selection: true,
        as_of: named.rows.clone(),
        ..Default::default()
    };
    let start = SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(start)),
    };
    let frames = client.search_shard(tokio_stream::iter([start])).await?;
    let mut frames = frames.into_inner();
    while let Some(frame) = frames.message().await? {
        if let Some(search_shard_response::Payload::Done(done)) = frame.payload {
            let hits = done.hits.iter();
            return Ok(hits
                .map(|hit| (hit.vector_id, hit.score.to_bits()))
                .collect());
        }
    }
    panic!("the shard search ended without its answer");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_selection_answers_from_the_version_named() {
    let corpus = unit_vectors(40_000, DIM, 0x57A6_0001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus[..1024 * DIM]);
    let config = pipestream_search::harness::stated_embedding(TEST_MODEL, DIM);
    let node = std::sync::Arc::new(NodeServiceImpl::new(None, config));
    let mut client = NodeLink::local(node);
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    client.configure_vector_backend(backend).await.unwrap();
    let rows = AddVectorsRequest::vectors_only(corpus, DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(&client, tokio_stream::iter([rows]))
        .await
        .unwrap();
    let vector = unit_vectors(1, DIM, 0x57A6_0002);
    let first = version(&mut client).await;
    let answered = select(&mut client, &first, &vector, 10).await;
    assert_eq!(answered.is_ok(), host_reads_4bit_planes(), "{answered:?}");
    if answered.is_err() {
        return;
    }
    for k in [10, 200, 1000] {
        let earlier = version(&mut client).await;
        let before = select(&mut client, &earlier, &vector, k).await.unwrap();
        assert_eq!(before.len(), k as usize);
        // Rows better than every other, others of no note, and a hit gone.
        let mut more = [&vector[..], &vector].concat();
        more.extend(unit_vectors(500, DIM, 0x57A6_0100 + u64::from(k)));
        let more = AddVectorsRequest::vectors_only(more, DIM as u32, TEST_MODEL);
        pipestream_search::harness::add_vectors(&client, tokio_stream::iter([more]))
            .await
            .unwrap();
        let gone = DeleteDocumentsRequest {
            doc_ids: vec![before[1].0],
            ..Default::default()
        };
        client.delete_documents(gone).await.unwrap();
        let again = select(&mut client, &earlier, &vector, k).await.unwrap();
        assert_eq!(again, before, "k {k}");
        let latest = version(&mut client).await;
        let now = select(&mut client, &latest, &vector, k).await.unwrap();
        assert_ne!(now, before, "k {k}");
    }
}
