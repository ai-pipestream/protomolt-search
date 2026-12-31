//! What a relay answers the calls that score a text with when a child is away.

use super::behind_relays::{limited, ways, TIMEOUT};
use super::*;
use common::in_process_node::serve_in_process;
use common::older_node::{serve_older_relay, Lacks};
use pipestream_search::link::NodeLink;
use pipestream_search::pb::bm25_query_stream_request::Payload as Down;
use pipestream_search::pb::bm25_query_stream_response::Payload as Up;
use pipestream_search::pb::{
    Bm25QueryRequest, Bm25QueryResponse, Bm25QueryStreamRequest, Bm25StreamCompletion, QueryIssue,
    QueryStatus,
};
use pipestream_search::relay::{merge_bm25_responses, RelayService};
use tonic::{Code, Status};

fn relay_over(fleet: &FaultyFleet) -> RelayService {
    RelayService::new(std::sync::Arc::new(limited(fleet.coordinator())))
}

/// Two words as a parent sends them to a relay.
fn words(left_out: Vec<String>, partial: bool) -> Bm25QueryRequest {
    Bm25QueryRequest {
        terms: vec!["document".into(), "zebra".into()],
        k: 8,
        global_doc_count: 8,
        global_total_doc_length: 24,
        global_doc_frequencies: vec![8, 4],
        left_out,
        allow_partial_results: partial,
        caller_timeout_ms: Some(TIMEOUT.as_millis() as u32),
        ..Default::default()
    }
}

/// The completion of `request` as a stream.
async fn streamed(
    relay: &mut NodeLink,
    request: Bm25QueryRequest,
) -> Result<Bm25StreamCompletion, Status> {
    let start = Bm25QueryStreamRequest {
        payload: Some(Down::Start(request)),
    };
    let (parent, sent) = mpsc::channel(1);
    parent.send(start).await.unwrap();
    let answer = relay.bm25_query_stream(ReceiverStream::new(sent)).await?;
    let mut answer = answer.into_inner();
    loop {
        let message = answer.message().await?.expect("a stream ends in one");
        if let Some(Up::Completion(completion)) = message.payload {
            return Ok(completion);
        }
    }
}

fn targets(issues: &[QueryIssue]) -> Vec<&str> {
    issues.iter().map(|issue| &issue.target[..]).collect()
}

/// A child that is down is lost to a search for words, streamed or not, and stays out of
/// the call that names it, although it is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_scores_words_without_a_child_and_says_so() {
    let fleet = FaultyFleet::start().await;
    let server = relay_over(&fleet).into_server(pipestream_search::MAX_MESSAGE_BYTES);
    let (mut relay, _) = serve_in_process(server);
    let of_shard_0 = |ids: Vec<u64>| ids.len() == SHARD_DOCS && ids.iter().all(|id| *id < 4);
    for (named, partial) in [(false, true), (true, true), (true, false)] {
        let case = format!("named {named}, partial {partial}");
        let left_out = || Vec::from_iter(named.then(|| fleet.primary.clone()));
        if !named {
            fleet.faults.take_down(Code::Unavailable);
        }
        let unary = relay.bm25_query(words(left_out(), partial)).await;
        let stream = streamed(&mut relay, words(left_out(), partial)).await;
        let strict = relay.bm25_query(words(vec![], false)).await;
        let strict_stream = streamed(&mut relay, words(vec![], false)).await;
        fleet.faults.heal();
        let (unary, stream) = (unary.expect(&case).into_inner(), stream.expect(&case));
        let scored = stream.response.as_ref().expect(&case);
        assert_eq!(scored.hits, unary.hits, "{case}");
        let ids = unary.hits.iter().map(|hit| hit.doc_id).collect();
        assert!(of_shard_0(ids), "{case}: {:?}", unary.hits);
        assert_eq!(
            (unary.left_out_heeded, scored.left_out_heeded),
            (named, named)
        );
        for (coverage, issues) in [
            (unary.coverage, &unary.issues),
            (stream.coverage, &stream.issues),
        ] {
            let told = (coverage.map(|it| it.shards_missing), targets(issues));
            // A parent that takes no partial answer named the node itself.
            let expected = match partial {
                true => (Some(1), vec![&fleet.primary[..]]),
                false => (Some(1), vec![]),
            };
            assert_eq!(told, expected, "{case}");
        }
        for strict in [strict.map(|_| ()), strict_stream.map(|_| ())] {
            match named {
                true => strict.expect("the child is well"),
                false => assert_eq!(strict.unwrap_err().code(), Code::Unavailable, "{case}"),
            }
        }
    }
}

/// Once rows of a child have gone up, others may have been held back by them. The
/// relay then answers no rows and names the child, for the parent to ask again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_certifies_nothing_after_rows_of_a_child_it_lost() {
    let fleet = FaultyFleet::start().await;
    let server = relay_over(&fleet).into_server(pipestream_search::MAX_MESSAGE_BYTES);
    let (mut relay, _) = serve_in_process(server);
    fleet.faults.bm25_rows_then_fail(Code::Unavailable);
    let lost = streamed(&mut relay, words(vec![], true)).await.unwrap();
    let refused = streamed(&mut relay, words(vec![], false)).await;
    fleet.faults.heal();
    assert_eq!(lost.status(), QueryStatus::Warn);
    assert!(lost.response.is_none());
    assert_eq!(targets(&lost.issues), [&fleet.primary]);
    let refused = refused.unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    assert!(refused.message().contains(&fleet.primary), "{refused}");
}

/// A relay that takes no names in the calls that score a text would give rows of a
/// child that is back since the first read. No answer of it is used then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_of_a_relay_that_reads_past_the_names_are_not_used() {
    let fleet = FaultyFleet::start().await;
    let relay = serve_older_relay(relay_over(&fleet), Lacks::KeywordNames).await;
    let request = || QueryRequest {
        k: 8,
        selection: Some(lexical_leaf("w", "document")),
        allow_partial_results: Some(true),
        ..Default::default()
    };
    let over = limited(fleet.coordinator_of(&[&relay])).with_bm25_stream(false);
    let whole = query(&over, request()).await.unwrap();
    assert_eq!(whole.hits.len(), 8, "a relay that is well serves as before");
    // The child is lost to the count of the words, when the versions are read.
    let over = limited(fleet.coordinator_of(&[&relay])).with_bm25_stream(false);
    fleet.faults.refuse_after("TermStats", 1, Code::Unavailable);
    let refused = query(&over, request()).await.unwrap_err();
    fleet.faults.heal();
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    assert!(refused.message().contains("leaves out"), "{refused}");
}

/// The connection to a child breaks once the child has said all it had to say.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_that_breaks_after_the_last_word_loses_nothing() {
    let fleet = FaultyFleet::start().await;
    for (way, over) in ways(&fleet, true) {
        let request = QueryRequest {
            k: 8,
            selection: Some(lexical_leaf("w", "document")),
            allow_partial_results: Some(true),
            ..Default::default()
        };
        fleet
            .faults
            .fail_at_end("Bm25QueryStream", Code::Unavailable);
        let answer = query(&over, request).await;
        fleet.faults.heal();
        let answer = answer.expect(way);
        assert_eq!((answer.hits.len(), answer.issues.len()), (8, 0), "{way}");
    }
}

/// A relay over an older relay and a node vouches for the names only when each of
/// them did.
#[test]
fn a_relay_says_that_the_names_were_heeded_when_every_child_did() {
    let child = |left_out_heeded| Bm25QueryResponse {
        left_out_heeded,
        ..Default::default()
    };
    for (first, second) in [(true, true), (true, false), (false, true), (false, false)] {
        let named = words(vec!["http://gone".into()], true);
        let merged = merge_bm25_responses(&named, vec![child(first), child(second)]).unwrap();
        assert_eq!(merged.left_out_heeded, first && second);
    }
}

/// The same of the call for the legs of a hybrid search.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legs_of_a_relay_that_reads_past_the_names_are_not_used() {
    let fleet = FaultyFleet::start().await;
    let relay = serve_older_relay(relay_over(&fleet), Lacks::HybridNames).await;
    let request = || {
        Request::new(HybridSearchRequest {
            text: "document".into(),
            vector: fleet.qvec.clone(),
            k: 8,
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            legs: Some(HybridLegOptions {
                fusion_mode: FusionMode::GlobalRank as i32,
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let over = limited(fleet.coordinator_of(&[&relay])).with_stream_search(true);
    let whole = over.hybrid_search(request()).await.unwrap().into_inner();
    assert_eq!(whole.hits.len(), 8, "a relay that is well serves as before");
    // The child is lost to the vector scan, and is back when the search runs again.
    fleet
        .faults
        .refuse_next("StreamSearch", 1, Code::Unavailable);
    let refused = over.hybrid_search(request()).await.unwrap_err();
    fleet.faults.heal();
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    assert!(refused.message().contains("leaves out"), "{refused}");
}
