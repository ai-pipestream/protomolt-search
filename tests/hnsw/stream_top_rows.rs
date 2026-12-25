//! The coordinator tells a streamed row search's shards how many rows it
//! keeps, and they leave out what cannot be among them. The answer is the one
//! the unary route gives, row for row, also when a replica takes over a shard
//! after part of its stream and when a seeded search runs again without its
//! cap.

use super::seeded_cap::{coordinator, fleet, query_vector, seeded_request, IDENTIFIED, K};
use super::seeded_changes::relay;
use super::seeded_pass::{check_cap, documents, local_only, search, TwoCopies};
use super::*;
use common::faulty_node::Faults;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{ScoredHit, SearchRequest, StartStreamSearch};
use std::collections::HashSet;
use tonic::Code;

fn rows(hits: &[ScoredHit]) -> Vec<(u64, u32)> {
    hits.iter()
        .map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect()
}

/// A streamed search for rows says how many it keeps. A search for parents does not: a
/// row under the last one kept may be the only one of its parent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_for_rows_says_how_many_it_keeps_and_one_for_parents_does_not() {
    let faults = Faults::default();
    let (addrs, _handles) = fleet(&faults).await;
    let streamed = coordinator(&addrs).with_stream_search(true);
    let rows = local_only(&seeded_request(&query_vector(0), None));
    let parents = SearchRequest {
        collapse_parents: true,
        floor_prune: None,
        floor_prune_mode: 0,
        ..rows.clone()
    };
    search(&streamed, rows).await;
    search(&streamed, parents).await;
    let kept: Vec<_> = faults
        .starts()
        .iter()
        .map(|start| start.keep_rows)
        .collect();
    assert_eq!(kept, [Some(K), None]);
}

/// A shard of 3,000 rows walks with 21 candidates more than the rows asked
/// for, and the answer says so on both routes, also through a relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_names_the_widest_beam_its_shards_walked_with() {
    let (addrs, _handles) = fleet(&Faults::default()).await;
    let relays = vec![
        relay(addrs[..2].to_vec()).await,
        relay(addrs[2..].to_vec()).await,
    ];
    let ask = local_only(&seeded_request(&query_vector(0), None));
    for entries in [&addrs, &relays] {
        for streaming in [false, true] {
            let coordinator = coordinator(entries).with_stream_search(streaming);
            let answer = search(&coordinator, ask.clone()).await;
            let asked = format!("{} entries, streaming {streaming}", entries.len());
            assert_eq!(answer.widest_beam, K + 21, "{asked}");
        }
    }
}

/// A walk still finding its best rows late doubles its beam. The answer says
/// how often, and what it widened to, the same on both routes and through a
/// relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_says_how_often_a_shard_doubled_its_beam() {
    let (addrs, _handles) = fleet(&Faults::default()).await;
    let relays = vec![
        relay(addrs[..2].to_vec()).await,
        relay(addrs[2..].to_vec()).await,
    ];
    let mut doubled = HashSet::new();
    for q in 0..12 {
        let ask = SearchRequest {
            k: 10,
            ..local_only(&seeded_request(&query_vector(q), None))
        };
        let mut answers = Vec::new();
        for entries in [&addrs, &relays] {
            for streaming in [false, true] {
                let coordinator = coordinator(entries).with_stream_search(streaming);
                let answer = search(&coordinator, ask.clone()).await;
                answers.push((answer.beam_doublings, answer.widest_beam));
            }
        }
        let (doublings, widest) = answers[0];
        assert_eq!(widest, (10 + 21) << doublings, "q{q}");
        assert_eq!(answers, vec![answers[0]; 4], "q{q}");
        doubled.insert(doublings);
    }
    assert!(doubled.len() > 1, "every search widened alike: {doubled:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_answer_is_the_unary_one() {
    let (addrs, _handles) = fleet(&Faults::default()).await;
    let streamed = coordinator(&addrs).with_stream_search(true);
    let unary = coordinator(&addrs).with_stream_search(false);
    for q in 0..20 {
        let seeded = seeded_request(&query_vector(q), None);
        let unpruned = SearchRequest {
            floor_prune: Some(false),
            floor_prune_mode: 0,
            ..seeded.clone()
        };
        for ask in [local_only(&seeded), unpruned, seeded] {
            let want = search(&unary, ask.clone()).await;
            let got = search(&streamed, ask).await;
            assert_eq!(rows(&got.hits), rows(&want.hits), "q{q}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_takes_over_a_stream_gives_the_whole_answer() {
    let copies = TwoCopies::serve(IDENTIFIED).await;
    let streamed = copies.both().with_stream_search(true);
    let unary = copies.replica_only().with_stream_search(false);
    copies.primary_faults.fail_after_rows(Code::Unavailable);
    for q in 0..8 {
        let seeded = seeded_request(&query_vector(q), Some(true));
        let want = search(&unary, local_only(&seeded)).await;
        let failed_over = search(&streamed, local_only(&seeded)).await;
        assert_eq!(documents(&failed_over.hits), documents(&want.hits), "q{q}");
        let again = search(&streamed, seeded).await;
        check_cap("run again without the cap", &again, true);
        assert_eq!(documents(&again.hits), documents(&want.hits), "q{q}");
    }
}

/// The rows one stream of the node or relay at `addr` sends, as ids and
/// score bits, best first.
async fn sent(addr: &str, keep_rows: Option<u32>) -> Vec<(u64, u32)> {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let start = StartStreamSearch {
        vector: query_vector(3),
        vector_field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        candidate_depth: Some(50),
        keep_rows,
        ..Default::default()
    };
    let start = StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(start)),
    };
    let answer = client.stream_search(tokio_stream::iter([start])).await;
    let mut stream = answer.unwrap().into_inner();
    let mut rows = Vec::new();
    while let Some(message) = stream.message().await.unwrap() {
        if let Some(stream_search_response::Payload::Batch(batch)) = message.payload {
            rows.extend(batch.hits.as_chunks::<12>().0.iter().map(|row| {
                let (id, score) = row.split_at(8);
                let score = f32::from_le_bytes(score.try_into().unwrap());
                (u64::from_le_bytes(id.try_into().unwrap()), score.to_bits())
            }));
        }
    }
    rows.sort_by(|a, b| {
        let (left, right) = (f32::from_bits(a.1), f32::from_bits(b.1));
        right.total_cmp(&left).then(a.0.cmp(&b.0))
    });
    rows
}

/// A shard leaves rows out only when asked to, and a relay passes the count
/// on to its children.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_and_a_relay_leave_rows_out_when_told_how_many_are_kept() {
    let (addrs, _handles) = fleet(&Faults::default()).await;
    let relay = relay(addrs.clone()).await;
    for addr in [&addrs[0], &relay] {
        let every = sent(addr, None).await;
        let few = sent(addr, Some(10)).await;
        assert!(few.len() < every.len(), "{} of {}", few.len(), every.len());
        assert_eq!(few[..10], every[..10]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_count_that_means_nothing_is_refused() {
    let (addrs, _handles) = fleet(&Faults::default()).await;
    let mut client = NodeServiceClient::connect(addrs[0].clone()).await.unwrap();
    for (keep_rows, collapse_parents) in [(0, false), (10, true)] {
        let start = StartStreamSearch {
            vector: query_vector(0),
            vector_field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            candidate_depth: Some(10),
            keep_rows: Some(keep_rows),
            collapse_parents,
            ..Default::default()
        };
        let start = StreamSearchRequest {
            payload: Some(stream_search_request::Payload::Start(start)),
        };
        let refused = client.stream_search(tokio_stream::iter([start])).await;
        let status = match refused {
            Err(status) => status,
            Ok(answer) => answer.into_inner().message().await.unwrap_err(),
        };
        assert_eq!(status.code(), Code::InvalidArgument, "{status}");
        assert!(status.message().contains("keep_rows"), "{status}");
    }
}
