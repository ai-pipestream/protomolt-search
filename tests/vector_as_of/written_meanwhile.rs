//! A vector query while a shard is written to.

use std::future::Future;

use super::*;

/// Add rows better than every other and delete `gone`. The answer that `ask` gets after
/// each version the node goes through on the way.
async fn overtake_in_steps<F: Future<Output = Answer>>(
    node: Arc<NodeServiceImpl>,
    gone: u64,
    ask: impl Fn() -> F,
) -> Vec<Answer> {
    let before = version(&node).await.stats_epoch;
    let mut states = Vec::new();
    for row in 0..2 {
        add_documents(&node, row..row + 1, 1 << 40).await;
        states.push(ask().await);
    }
    add_vectors(&node, [target(), target()].concat()).await;
    states.push(ask().await);
    delete(&node, vec![gone]).await;
    states.push(ask().await);
    let passed = version(&node).await.stats_epoch - before;
    assert_eq!(passed, states.len() as u64, "a version nobody saw");
    states
}

/// Each query is asked once more for every call it makes after its first, with
/// one shard written to right before that call. It answers from before the write or, when
/// it searched ahead and then heard of a new version, from that one. Its rows and the
/// versions that its cursor names are those of one state.
#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_or_change_a_vector_query() {
    let fleet = fleet().await;
    for (what, query) in queries() {
        for streamed in [false, true] {
            let (coordinator, query) = (fleet.coordinator.clone(), query.clone());
            let ask = move || {
                let (coordinator, query) = (coordinator.clone(), query.clone());
                async move { ask(&coordinator, query, streamed).await.unwrap() }
            };
            let before = [
                "SearchShard",
                "StreamSearch",
                "ExactVectorRescore",
                "FetchValues",
            ]
            .map(|rpc| (rpc, fleet.faults[0].calls(rpc)));
            ask().await;
            let made = before
                .into_iter()
                .filter(|(rpc, calls)| fleet.faults[0].calls(rpc) > *calls);
            let made: Vec<_> = made.map(|(rpc, _)| rpc).collect();
            assert!(made.contains(&"FetchValues") && made.len() >= 2, "{made:?}");
            for rpc in made {
                let case = format!("{what}, streamed {streamed}, a write before {rpc}");
                let expected = ask().await;
                assert_eq!(expected.0.len(), K as usize, "{case}");
                assert!(!expected.1.is_empty(), "{case}: a cursor");
                let gone = expected.0.iter().find(|(row, _)| *row < 1000);
                let gone = gone.expect("a row of shard 0").0;
                let write = overtake_in_steps(fleet.nodes[0].clone(), gone, ask.clone());
                let (wrote, written) = tokio::sync::oneshot::channel();
                // In a task of its own: a search that is dropped doesn't cut it short.
                let write = async { wrote.send(write.await).expect("the test awaits it") };
                fleet.faults[0].change_after(rpc, 0, async {
                    tokio::spawn(write).await.expect("the write");
                });
                let answer = ask().await;
                let states = written.await.expect(&case);
                let now = ask().await;
                assert_eq!(Some(&now), states.last(), "{case}");
                assert_ne!(now.0, expected.0, "{case}: the write is seen afterwards");
                assert!(
                    answer == expected || states.contains(&answer),
                    "{case}: {answer:?} of {expected:?} and {states:?}"
                );
            }
        }
    }
}
