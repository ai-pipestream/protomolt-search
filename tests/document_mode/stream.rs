//! Document mode on `QueryStream`: the final answer is the unary one, and
//! the revisions before it carry rows, never groups.

use super::*;
use pipestream_search::pb::{
    query_stream_response::Payload, QueryStatus, QueryStreamCompletion, QueryStreamPhase,
    QueryStreamRequest, QueryStreamRevision,
};
use tokio_stream::StreamExt;

/// The revisions of a stream and its completion, which ends it.
async fn run(
    coordinator: &CoordinatorServiceImpl,
    request: QueryRequest,
) -> (Vec<QueryStreamRevision>, QueryStreamCompletion) {
    let request = QueryStreamRequest {
        query: Some(request),
        ..Default::default()
    };
    let mut stream = coordinator
        .query_stream(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    let (mut revisions, mut completion) = (Vec::new(), None);
    while let Some(message) = stream.next().await {
        assert!(completion.is_none(), "a message after the completion");
        match message.unwrap().payload.unwrap() {
            Payload::Revision(revision) => revisions.push(revision),
            Payload::Completion(done) => completion = Some(done),
        }
    }
    (revisions, completion.expect("a completion ends the stream"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_ends_in_the_documents_the_unary_route_returns() {
    let fleet = start_fleet().await;
    let trees = relay::trees(&fleet.addrs).await;
    let through_relays = CoordinatorServiceImpl::new(trees.roots[0].1.clone())
        .with_bm25(Some(fleet.analysis.clone()), Default::default());
    for (over, coordinator) in [("nodes", &fleet.coordinator), ("relays", &through_relays)] {
        for (name, selection, pool) in relay::selections(&fleet) {
            let told = format!("{name} over {over}");
            let request = relay::ask(&selection, pool);
            let unary = query(coordinator, request.clone()).await.unwrap();
            let (revisions, done) = run(coordinator, request).await;
            assert_eq!(
                done.status,
                QueryStatus::Success as i32,
                "{told}: {}",
                done.error_message
            );
            let streamed = done.response.expect("a served stream has a response");
            assert_eq!(streamed.groups, unary.groups, "{told}");
            assert_eq!(streamed.hits, unary.hits, "{told}");
            let last = revisions.last().unwrap();
            assert_eq!(last.phase, QueryStreamPhase::Final as i32, "{told}");
            assert_eq!(done.final_revision, last.revision, "{told}");
            let final_rows: Vec<(u64, u32)> = last
                .hits
                .iter()
                .map(|hit| (hit.doc_id, hit.score.to_bits()))
                .collect();
            let page: Vec<(u64, u32)> = unary
                .hits
                .iter()
                .map(|hit| (hit.doc_id, hit.score.to_bits()))
                .collect();
            assert_eq!(final_rows, page, "{told}");
        }
    }
}

/// A shard lost in the selection or the expansion: the stream completes with
/// the partial documents the unary route gives, or fails as it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_that_loses_a_shard_completes_as_the_unary_route_does() {
    let fleet = shard_loss::fleet().await;
    for (kind, rpc) in [
        ("dense", "ExpandParents"),
        ("lexical", "ExpandParents"),
        ("rrf", "ShardLegs"),
    ] {
        let ask = |partial| {
            let order = Some(DocumentChunkOrder::Score);
            shard_loss::request(kind, &fleet.qvec, 3, order, partial)
        };
        fleet.faults[1].refuse(rpc, Code::Unavailable);
        let unary = query(&fleet.coordinator, ask(true)).await;
        let (_, partial) = run(&fleet.coordinator, ask(true)).await;
        let (_, strict) = run(&fleet.coordinator, ask(false)).await;
        fleet.faults[1].heal();
        let unary = unary.unwrap();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{kind}");
        let streamed = partial.response.expect("a partial answer is an answer");
        assert!(!streamed.groups.is_empty(), "{kind}");
        assert!(streamed.groups.iter().all(|g| !g.complete), "{kind}");
        assert_eq!(streamed.groups, unary.groups, "{kind}");
        assert_eq!(strict.status, QueryStatus::Failed as i32, "{kind}");
        assert_eq!(strict.error_code, Code::Unavailable as u32, "{kind}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_document_mode_the_unary_route_refuses_fails_the_stream_alike() {
    let fleet = start_fleet().await;
    let request = QueryRequest {
        document: document_mode(1, DocumentChunkOrder::Score),
        ..relay::ask(&dense_leaf(&fleet.qvec), 0)
    };
    let unary = query(&fleet.coordinator, request.clone())
        .await
        .unwrap_err();
    assert!(unary.message().contains("max_chunks_per_document"));
    let (_, done) = run(&fleet.coordinator, request).await;
    assert_eq!(done.status, QueryStatus::Failed as i32);
    assert!(done.response.is_none());
    assert_eq!(done.error_code, unary.code() as u32);
    assert_eq!(done.error_message, unary.message());
}
