//! Staged selection of rows added between two searches.

use super::*;
use pipestream_search::harness::embedded_backend_request;
use pipestream_search::link::NodeLink;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::search_shard_response;

const ROWS: usize = 40_000;

/// A shard with the first [`ROWS`] rows of `corpus`.
async fn shard(corpus: &[f32]) -> NodeLink {
    let (shift, scale) = fit_calibration(DIM, 4, &corpus[..1024 * DIM]);
    let config = pipestream_search::harness::stated_embedding(TEST_MODEL, DIM);
    let node = std::sync::Arc::new(NodeServiceImpl::new(None, config));
    let mut link = NodeLink::local(node);
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    link.configure_vector_backend(backend).await.unwrap();
    add(&mut link, &corpus[..ROWS * DIM]).await;
    link
}

async fn add(link: &mut NodeLink, rows: &[f32]) {
    let rows = AddVectorsRequest::vectors_only(rows.to_vec(), DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(link, tokio_stream::iter([rows]))
        .await
        .unwrap();
}

/// The staged selection's rows and score bits, best first. A shard that
/// cannot select in stages refuses the request.
async fn select(
    link: &mut NodeLink,
    vector: &[f32],
    k: u32,
) -> Result<Vec<(u64, u32)>, tonic::Status> {
    let start = StartShardSearch {
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: vector.to_vec(),
        k,
        staged_selection: true,
        ..Default::default()
    };
    let start = SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(start)),
    };
    let frames = link.search_shard(tokio_stream::iter([start])).await?;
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

/// A shard that is searched between small additions keeps what its last
/// search worked out for the rows it had. It answers as a shard that got the
/// same rows before its first search.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_searched_between_additions_answers_as_one_that_was_not() {
    let added = [1usize, 30, 1, 64, 200];
    let corpus = unit_vectors(ROWS + added.iter().sum::<usize>(), DIM, 0x57A6_0021);
    let mut searched = shard(&corpus).await;
    let answer = select(&mut searched, &corpus[..DIM], 10).await;
    assert_eq!(answer.is_ok(), host_reads_4bit_planes(), "{answer:?}");
    if answer.is_err() {
        return;
    }
    let mut end = ROWS;
    for rows in added {
        let more = &corpus[end * DIM..(end + rows) * DIM];
        add(&mut searched, more).await;
        end += rows;
        let mut fresh = shard(&corpus).await;
        add(&mut fresh, &corpus[ROWS * DIM..end * DIM]).await;
        // Near the first and the last row added, and near an old one.
        for near in [end - rows, end - 1, 7] {
            let vector = &corpus[near * DIM..(near + 1) * DIM];
            for k in [10, 200] {
                let found = select(&mut searched, vector, k).await.unwrap();
                assert_eq!(found[0].0, near as u64);
                let expected = select(&mut fresh, vector, k).await.unwrap();
                assert_eq!(found, expected, "{rows} rows added, near {near}, k {k}");
            }
        }
    }
}
