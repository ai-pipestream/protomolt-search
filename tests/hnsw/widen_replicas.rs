//! Shards that widen their graph walks together when one of them has two
//! copies, on real nodes: the copy that wins a race, or takes over from one
//! that failed, waits for the bar in the shard's place, and the answer is
//! the one it gives when it is the shard's only copy.

use super::seeded_cap::{append_identified, identified_coordinator};
use super::seeded_changes::dir::tempdir;
use super::seeded_changes::{configure_as, delete};
use super::widen_together::{
    ask, config, flush, on_side, rows_of, search, shard, Shard, GONE, ROWS,
};
use super::*;
use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{QueryIssueReason, QueryStatus, SearchRequest, SearchResponse};
use std::collections::BTreeSet;
use std::time::Duration;
use tonic::Code;

const K: u32 = 10;
const HEDGE: Duration = Duration::from_millis(30);
/// Longer than any answer here takes: a copy this slow has lost the race.
const LOSES: Duration = Duration::from_secs(20);

/// Shard 0 in two copies, and shard 1.
struct Fleet {
    primary: Shard,
    replica: Shard,
    other: Shard,
}

/// The documents of the first shard of `shard`, added the other way round:
/// this copy numbers them on its own and has a graph of its own.
async fn turned_copy(tag: &str) -> Shard {
    let dir = tempdir(&format!("widen_{tag}_replica"));
    let node = NodeServiceImpl::open(config(&dir, 0), None).unwrap();
    let faults = Faults::default();
    let (addr, _) = serve_faulty(node, faults.clone()).await;
    configure_as(&addr, &fixtures::fixed_graph_index()).await;
    let ids: Vec<usize> = (0..ROWS).rev().collect();
    let rows = on_side(ROWS, 1.0, 0x71DE_0000);
    let turned = rows.as_chunks::<DIM>().0.iter().rev().flatten();
    append_identified(&addr, &ids, 1, turned.copied().collect()).await;
    delete(&addr, (0..GONE).map(|gone| ROWS - 1 - gone).collect()).await;
    flush(&addr).await;
    Shard { dir, addr, faults }
}

impl Fleet {
    async fn serve(tag: &str) -> Self {
        Self {
            primary: shard(tag, 0, None).await,
            replica: turned_copy(tag).await,
            other: shard(tag, 1, None).await,
        }
    }

    /// Shard 0 asked at `copy` alone.
    fn only(&self, copy: &Shard) -> CoordinatorServiceImpl {
        identified_coordinator(vec![copy.addr.clone(), self.other.addr.clone()])
            .with_stream_search(true)
    }

    /// Both copies of shard 0 at hand, raced after `hedge_delay`.
    fn both(&self, hedge_delay: Option<Duration>) -> CoordinatorServiceImpl {
        self.only(&self.primary)
            .with_replicas(vec![Some(self.replica.addr.clone()), None])
            .with_limits(FanoutLimits {
                hedge_delay,
                ..Default::default()
            })
    }

    /// The queries that `copy` pauses for: its walk widens when it decides
    /// alone. With each, the whole answer when `copy` is shard 0.
    async fn pausing(&self, copy: &Shard) -> Vec<(u64, SearchResponse)> {
        let alone = identified_coordinator(vec![copy.addr.clone()]).with_stream_search(true);
        let mut found = Vec::new();
        for q in 0..20 {
            if search(&alone, ask(q, K)).await.beam_doublings > 0 {
                let want = search(&self.only(copy), ask(q, K)).await;
                assert_eq!(want.hits.len(), K as usize);
                assert_eq!(want.widenings_skipped, 0);
                found.push((q, want));
            }
        }
        assert!(found.len() > 1, "{} queries pause", found.len());
        let widened = found.iter().filter(|(_, want)| want.beam_doublings > 0);
        assert!(widened.count() > 0, "no walk goes on after its wait");
        found
    }

    /// How many streams each copy of shard 0 was asked for.
    fn calls(&self) -> [usize; 2] {
        [&self.primary, &self.replica].map(|copy| copy.faults.calls("StreamSearch"))
    }

    fn heal(&self) {
        self.primary.faults.heal();
        self.replica.faults.heal();
    }
}

/// `got` is `want`, rows and work, and holds no document twice.
fn assert_same_rows(got: &SearchResponse, want: &SearchResponse, case: &str) {
    assert_eq!(rows_of(got), rows_of(want), "{case}");
    assert_eq!(got.beam_doublings, want.beam_doublings, "{case}");
    let keys = got.hits.iter().map(|hit| {
        let identity = hit.identity.as_ref().expect("an identified row");
        &identity.document_key
    });
    let documents: BTreeSet<_> = keys.collect();
    assert_eq!(documents.len(), got.hits.len(), "{case}");
}

/// A whole answer: SUCCESS when the primary gave it, WARN naming shard 0
/// when its replica did, and nothing else named.
fn assert_answered_by(got: &SearchResponse, replica: bool, case: &str) {
    let named: Vec<_> = got
        .issues
        .iter()
        .map(|it| (it.reason(), it.shard))
        .collect();
    let (status, want) = match replica {
        true => (
            QueryStatus::Warn,
            vec![(QueryIssueReason::ReplicaAnswered, Some(0))],
        ),
        false => (QueryStatus::Success, Vec::new()),
    };
    assert_eq!(got.status, status as i32, "{case}");
    assert_eq!(named, want, "{case}");
}

/// Whichever copy wins the race waits and is told the bar; the answer is
/// that copy's, as if the shard had no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_copy_that_wins_a_race_waits_and_goes_on_for_its_shard() {
    let fleet = Fleet::serve("race").await;
    let coordinator = fleet.both(Some(HEDGE));
    for replica_wins in [true, false] {
        let copy = [&fleet.primary, &fleet.replica][usize::from(replica_wins)];
        for (q, want) in fleet.pausing(copy).await {
            let case = format!("q{q}, replica_wins={replica_wins}");
            if replica_wins {
                fleet.primary.faults.slow_start("StreamSearch", LOSES);
            } else {
                // Late enough to be raced, and still first.
                let late = Duration::from_millis(300);
                fleet.primary.faults.slow_start("StreamSearch", late);
                fleet.replica.faults.slow_start("StreamSearch", LOSES);
            }
            let before = fleet.calls();
            let got = search(&coordinator, ask(q, K)).await;
            fleet.heal();
            assert_eq!(fleet.calls(), before.map(|calls| calls + 1), "{case}");
            assert_same_rows(&got, &want, &case);
            assert_answered_by(&got, replica_wins, &case);
            assert_eq!(got.widenings_skipped, 0, "{case}");
        }
    }
}

/// A copy that won the race, waited, and is lost before it certifies the
/// rest: what it sent is the shard's answer, the reply counts the widening
/// it did not finish, and the copy it beat is not asked again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_race_winner_lost_after_its_wait_leaves_its_rows_and_no_copy_is_asked_again() {
    let fleet = Fleet::serve("lost").await;
    let coordinator = fleet.both(Some(HEDGE));
    for (q, want) in fleet.pausing(&fleet.replica).await {
        fleet.primary.faults.slow_start("StreamSearch", LOSES);
        fleet.replica.faults.rows_then_fail(Code::Unavailable);
        let before = fleet.calls();
        let strict = SearchRequest {
            allow_partial_results: Some(false),
            ..ask(q, K)
        };
        let got = search(&coordinator, strict).await;
        fleet.heal();
        assert_eq!(fleet.calls(), before.map(|calls| calls + 1), "q{q}");
        assert_eq!(rows_of(&got), rows_of(&want), "q{q}");
        assert_eq!(got.widenings_skipped, 1, "q{q}");
        // The search takes no partial answer and has none: the replica
        // answered for shard 0, and its wider walk was not finished.
        assert_eq!(got.status, QueryStatus::Warn as i32, "q{q}");
        let named: Vec<_> = (got.issues.iter())
            .map(|it| (it.reason(), it.shard))
            .collect();
        let want = [
            (QueryIssueReason::ReplicaAnswered, Some(0)),
            (QueryIssueReason::WideningSkipped, Some(0)),
        ];
        assert_eq!(named, want, "q{q}");
        let coverage = got.coverage.unwrap();
        assert_eq!((coverage.shards_complete, coverage.shards_missing), (2, 0));
    }
}

/// A primary that breaks in the middle of its scan, before it could wait:
/// the replica that takes over waits in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_takes_over_waits_and_goes_on_for_its_shard() {
    let fleet = Fleet::serve("failover").await;
    let coordinator = fleet.both(None);
    for (q, want) in fleet.pausing(&fleet.replica).await {
        fleet.primary.faults.fail_after_rows(Code::Unavailable);
        let before = fleet.calls();
        let got = search(&coordinator, ask(q, K)).await;
        fleet.heal();
        assert_eq!(fleet.calls(), before.map(|calls| calls + 1), "q{q}");
        assert_same_rows(&got, &want, &format!("q{q}"));
        assert_eq!(got.widenings_skipped, 0, "q{q}");
        // The reply says that shard 0 failed over, and nothing else.
        let reasons: Vec<i32> = got.issues.iter().map(|issue| issue.reason).collect();
        assert_eq!(reasons, [QueryIssueReason::ReplicaFailover as i32], "q{q}");
        let coverage = got.coverage.unwrap();
        assert_eq!((coverage.shards_complete, coverage.shards_missing), (2, 0));
    }
}
