//! What a query asks its shards at the same time, and that the answers stand
//! for the same rows as when it waits for each of them.

use super::*;
use std::time::Duration;

const VERSIONS: &str = "TermStats";
const BACKEND: &str = "GetVectorBackend";
const IDENTITIES: &str = "FetchValues";

fn dense_queries(fleet: &FaultyFleet) -> [(&'static str, SelectionQuery); 2] {
    [
        ("dense", dense_leaf("vec", &fleet.qvec)),
        (
            "composite",
            composite(
                SelectionOperator::Or,
                vec![dense_leaf("vec", &fleet.qvec), lexical_leaf("lex", "zebra")],
                Some(selection_score_strategy::Strategy::Rrf(RrfScore::default())),
            ),
        ),
    ]
}

fn asking(selection: SelectionQuery) -> QueryRequest {
    QueryRequest {
        k: 5,
        selection: Some(selection),
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        ..Default::default()
    }
}

/// Run `request` with every call of `held` on shard 1 left waiting, tell
/// `meanwhile` once nothing moves any more, and return the answer after.
async fn held(
    fleet: &FaultyFleet,
    request: QueryRequest,
    held: &'static str,
    meanwhile: impl FnOnce(),
) -> QueryResponse {
    let coordinator = fleet.coordinator();
    fleet.faults.hold(held);
    let answer = query(&coordinator, request);
    tokio::pin!(answer);
    let wait = Duration::from_millis(u64::from(SHARD_TIMEOUT_MS) / 2);
    let early = tokio::time::timeout(wait, &mut answer).await;
    assert!(early.is_err(), "no answer without {held}");
    meanwhile();
    fleet.faults.heal();
    answer.await.unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_dense_query_asks_for_versions_and_backends_at_once() {
    let fleet = FaultyFleet::start().await;
    for (name, selection) in dense_queries(&fleet) {
        let whole = query(&fleet.coordinator(), asking(selection.clone()))
            .await
            .unwrap();
        for first in [VERSIONS, BACKEND] {
            let calls = |rpc| fleet.shard_0_calls.calls(rpc);
            let (versions, backends) = (calls(VERSIONS), calls(BACKEND));
            let answer = held(&fleet, asking(selection.clone()), first, || {
                assert_eq!(calls(VERSIONS), versions + 1, "{name}, {first} held");
                assert_eq!(calls(BACKEND), backends + 1, "{name}, {first} held");
            })
            .await;
            assert_eq!(rows(&answer), rows(&whole), "{name}, {first} held");
            assert_eq!(answer.dense_execution, whole.dense_execution, "{name}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_query_without_a_dense_leaf_asks_for_no_backend() {
    let fleet = FaultyFleet::start().await;
    let request = asking(lexical_leaf("lex", "zebra"));
    query(&fleet.coordinator(), request).await.unwrap();
    assert_eq!(fleet.faults.calls(BACKEND), 0);
}

#[tokio::test(start_paused = true)]
async fn the_rows_are_named_while_the_versions_are_read_again() {
    let fleet = FaultyFleet::start().await;
    let mut queries = dense_queries(&fleet).to_vec();
    queries.push(("lexical", lexical_leaf("lex", "zebra")));
    for (name, selection) in queries {
        let versions = fleet.shard_0_calls.calls(VERSIONS);
        query(&fleet.coordinator(), asking(selection.clone()))
            .await
            .unwrap();
        // One read pins, one validates; lexical statistics come on top.
        let whole = fleet.shard_0_calls.calls(VERSIONS) - versions;
        let versions = fleet.shard_0_calls.calls(VERSIONS);
        held(&fleet, asking(selection), IDENTITIES, || {
            let asked = fleet.shard_0_calls.calls(VERSIONS) - versions;
            assert_eq!(asked, whole, "{name}");
        })
        .await;
    }
}

/// Delete a row of shard 1 a moment from now, once what went out beside the
/// call this holds up has been answered.
pub(super) fn delete_a_row(fleet: &FaultyFleet, row: u64) -> impl std::future::Future<Output = ()> {
    let mut node = fleet.steady_link();
    async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let request = DeleteDocumentsRequest {
            doc_ids: vec![row],
            ..Default::default()
        };
        let deleted = node.delete_documents(request).await.unwrap();
        assert_eq!(deleted.into_inner().deleted, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_backend_read_older_than_the_pinned_version_is_read_again() {
    let fleet = FaultyFleet::start().await;
    let request = || asking(dense_leaf("vec", &fleet.qvec));
    let coordinator = fleet.coordinator();
    let before = fleet.faults.calls(BACKEND);
    query(&coordinator, request()).await.unwrap();
    let settled = fleet.faults.calls(BACKEND) - before;

    let row = SHARD_DOCS as u64;
    fleet
        .faults
        .change_after(VERSIONS, 0, delete_a_row(&fleet, row));
    let before = fleet.faults.calls(BACKEND);
    let answer = query(&coordinator, request()).await.unwrap();
    assert!(fleet.faults.changed());
    assert_eq!(fleet.faults.calls(BACKEND) - before, settled + 1);
    let after = query(&coordinator, request()).await.unwrap();
    assert_eq!(rows(&answer), rows(&after));
    assert_eq!(answer.dense_execution, after.dense_execution);
}

fn hit_of_shard_1(answer: &QueryResponse) -> u64 {
    let mut rows = answer.hits.iter().map(|hit| hit.doc_id);
    rows.find(|row| *row >= SHARD_DOCS as u64)
        .expect("a hit of shard 1")
}

/// Every call of a shard asked directly names the rows it pinned. A relay names
/// none, so a query beside one reads the versions again, and is refused when a
/// row went before that. The identities are read at the same moment, of the
/// rows as pinned.
#[tokio::test(start_paused = true)]
async fn a_row_deleted_while_the_answer_is_certified_is_never_left_half_in_it() {
    let fleet = FaultyFleet::start().await;
    let request = || asking(dense_leaf("vec", &fleet.qvec));
    for coordinator in [fleet.coordinator(), fleet.beside_a_relay()] {
        let before = query(&coordinator, request()).await.unwrap();
        let row = hit_of_shard_1(&before);
        fleet
            .faults
            .change_after(IDENTITIES, 0, delete_a_row(&fleet, row));
        let answer = query(&coordinator, request()).await.unwrap();
        assert!(fleet.faults.changed());
        assert_eq!(rows(&answer), rows(&before), "of the version it pinned");
        let after = query(&coordinator, request()).await.unwrap();
        assert_ne!(rows(&after), rows(&before));
    }

    let relayed = fleet.beside_a_relay();
    let row = hit_of_shard_1(&query(&relayed, request()).await.unwrap());
    fleet
        .faults
        .change_after(VERSIONS, 1, delete_a_row(&fleet, row));
    let refused = query(&relayed, request()).await.unwrap_err();
    assert!(fleet.faults.changed());
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    query(&relayed, request()).await.unwrap();
}
