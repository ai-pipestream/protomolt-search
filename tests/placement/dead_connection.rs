//! The connection to a shard dies without a word. A search and a write that wait for it
//! end, and later ones are answered.

use std::time::Duration;

use tokio::sync::watch;

use super::line::{Line, State};
use super::*;

/// More than it takes to find out, and less than a silent connection is allowed.
const SOON: Duration = Duration::from_secs(16);

/// A coordinator with three documents, one of them in a shard behind a line.
struct Behind {
    coordinator: CoordinatorServiceImpl,
    line: Line,
    state: watch::Sender<State>,
}

impl Behind {
    /// The connections that are open now die. New ones are well.
    fn loses_its_connections(&self) {
        let dead = self.line.connections();
        self.state.send_modify(|state| state.dead = dead);
    }
}

async fn behind_a_line() -> Behind {
    let nodes = leaf_nodes().await;
    let mut addrs: Vec<String> = nodes.iter().map(|n| n.0.clone()).collect();
    let (state, seen) = watch::channel(State::default());
    let line = Line::to(&addrs[1], None, seen).await;
    addrs[1] = line.addr.clone();
    let coordinator = coordinator(&addrs, false);
    routed(&coordinator, &[0, 1, 2]).await.unwrap();
    Behind {
        coordinator,
        line,
        state,
    }
}

async fn found(coordinator: &CoordinatorServiceImpl) -> Result<QueryResponse, tonic::Status> {
    let all = request(cel("f", "year > 0"));
    let answer = SearchService::query(coordinator, Request::new(all)).await?;
    Ok(answer.into_inner())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_search_ends_and_the_next_one_is_whole() {
    let behind = behind_a_line().await;
    let coordinator = &behind.coordinator;
    assert_eq!(found(coordinator).await.unwrap().hits.len(), 3);
    behind.loses_its_connections();
    let first = tokio::time::timeout(SOON, found(coordinator)).await;
    // It lost a shard, and says so.
    match first.expect("the search waits for a dead connection") {
        Ok(answer) => assert!(answer.hits.len() == 2 && !answer.issues.is_empty()),
        Err(status) => assert_eq!(status.code(), tonic::Code::Unavailable, "{status}"),
    }
    // A call that is made while the dead connection is taken down can still be handed to it.
    let whole = async { while found(coordinator).await.unwrap().hits.len() < 3 {} };
    let next = tokio::time::timeout(Duration::from_secs(1), whole).await;
    next.expect("later searches lose the shard as well");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_ends_and_the_next_one_is_taken() {
    let behind = behind_a_line().await;
    let coordinator = &behind.coordinator;
    behind.loses_its_connections();
    let first = tokio::time::timeout(SOON, routed(coordinator, &[7])).await;
    first
        .expect("the write waits for a dead connection")
        .unwrap_err();
    while let Err(status) = routed(coordinator, &[7]).await {
        assert_eq!(status.code(), tonic::Code::Cancelled, "{status}");
    }
    assert_eq!(found(coordinator).await.unwrap().hits.len(), 4);
}
