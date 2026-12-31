//! A paused shard that goes on alone before any bar, because its node can
//! keep its walks no longer.

use super::*;

fn at_once(result: &StreamRunResult) -> u32 {
    crate::coordinator::results::widenings_at_once(&result.summaries)
}

/// The summary of a shard that paused and then went on with every walk.
fn went_on_alone(emitted: u64, best: &[f32]) -> StreamSearchResponse {
    let mut done = scan(emitted, best, 1);
    done.widening.as_mut().unwrap().at_once = 1;
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Summary(done)),
    }
}

/// Shard A pauses and then goes on alone: the row it finds late and its
/// summary come before shard B has said a word, and so before any bar. The
/// row is in the answer. B is told a bar when it pauses, over what both
/// reported. Nothing was skipped, so the answer has no warning, and it
/// counts the shard that widened alone.
#[tokio::test(start_paused = true)]
async fn a_paused_shard_that_goes_on_alone_before_the_bar_is_taken_at_its_word() {
    let filters = RequestFilters::default();
    // A search that takes no partial answer: this one is whole.
    let coordinator = scoped(false);
    let (mut run, mut shards) = two_shard_run(query(&filters));
    send(&shards, A, from_a()).await;
    take(&mut run, &coordinator).await.unwrap();
    let late = vec![one_row(2, 0.85, b"a2"), went_on_alone(2, &[0.9, 0.85])];
    send(&shards, A, late).await;
    take(&mut run, &coordinator).await.unwrap();
    assert_eq!(bars(&mut shards.requests[0]), [], "it waited for none");
    send(&shards, B, from_b()).await;
    take(&mut run, &coordinator).await.unwrap();
    assert_eq!(
        bars(&mut shards.requests[1]),
        [StreamWidenBar { score: Some(0.4) }],
        "the scores A reported when it paused still count"
    );
    send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(ids(&result), [1, 2]);
    assert_eq!((skipped(&result), at_once(&result)), (0, 1));
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Success);
    assert_eq!(outcome.issues, []);
    assert_eq!(outcome.coverage.shards_complete, 2);
}

/// A shard that went on alone and breaks off on its way has sent rows past
/// its pause and no summary: its answer up to the pause stands with those
/// rows, and the answer says that the shard's wider walk was not finished.
#[tokio::test(start_paused = true)]
async fn a_shard_that_fails_while_it_goes_on_alone_is_reported() {
    let filters = RequestFilters::default();
    let coordinator = scoped(false);
    let (mut run, shards) = two_shard_run(query(&filters));
    in_the_request(&mut run, &coordinator);
    send(&shards, A, from_a()).await;
    send(&shards, A, vec![one_row(2, 0.85, b"a2")]).await;
    take(&mut run, &coordinator).await.unwrap();
    let gone = Status::unavailable("shard A went away");
    shards.replies.send((A, Err(gone))).await.unwrap();
    send(
        &shards,
        B,
        vec![one_row(11, 0.8, b"b"), settled(1, &[0.8], 0)],
    )
    .await;
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(ids(&result), [1, 2]);
    assert_eq!((skipped(&result), at_once(&result)), (1, 0));
    assert_eq!(
        coordinator.children_that_failed_a_whole_answer(),
        [0usize; 0]
    );
    says_skipped(&coordinator, &[0]);
}
