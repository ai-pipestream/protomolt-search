//! Document mode over relays: the same documents, chunks and scores as over
//! the nodes themselves, and a child lost below a relay told apart from a
//! whole answer.

use super::*;
use pipestream_search::harness::start_relay;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    DocumentVisibility, ExpandParentsRequest, QueryStatus, SelectionOperator,
};

pub(super) async fn relay_over(children: &[&str]) -> (String, ShardGuard) {
    let (addr, _relay, task) = start_relay(children.iter().map(|c| c.to_string()).collect()).await;
    (addr, task.into())
}

/// The three nodes under two relays, and under one relay over those two.
pub(super) struct Trees {
    pub(super) roots: Vec<(&'static str, Vec<String>)>,
    _relays: Vec<ShardGuard>,
}

pub(super) async fn trees(nodes: &[String]) -> Trees {
    let (a, first) = relay_over(&[&nodes[0], &nodes[1]]).await;
    let (b, second) = relay_over(&[&nodes[2]]).await;
    let (top, third) = relay_over(&[&a, &b]).await;
    Trees {
        roots: vec![("one level", vec![a, b]), ("two levels", vec![top])],
        _relays: vec![first, second, third],
    }
}

fn over(fleet: &Fleet, shards: &[String]) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(shards.to_vec())
        .with_bm25(Some(fleet.analysis.clone()), Default::default())
}

/// Each selection document mode serves, with the pool depth it needs.
pub(super) fn selections(fleet: &Fleet) -> Vec<(&'static str, SelectionQuery, u32)> {
    let mut out = vec![
        ("dense", dense_leaf(&fleet.qvec), 0),
        ("lexical", lexical_leaf("zebra"), 0),
        ("filtered", scenarios::filtered(&fleet.qvec, "year >= 9"), 0),
    ];
    for (name, strategy) in hybrid::fused_strategies() {
        let fused = hybrid::composite(fleet, SelectionOperator::Or, strategy);
        out.push((name, fused, 16));
    }
    out
}

pub(super) fn ask(selection: &SelectionQuery, selection_k: u32) -> QueryRequest {
    QueryRequest {
        k: 4,
        selection_k,
        selection: Some(selection.clone()),
        collapse: parent_collapse(),
        document: document_mode(SHARD_ROWS as u32, DocumentChunkOrder::Score),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn documents_through_relays_equal_the_documents_over_the_nodes() {
    let fleet = start_fleet().await;
    let trees = trees(&fleet.addrs).await;
    for (name, selection, pool) in selections(&fleet) {
        for order in [DocumentChunkOrder::Score, DocumentChunkOrder::Position] {
            let request = QueryRequest {
                document: document_mode(SHARD_ROWS as u32, order),
                ..ask(&selection, pool)
            };
            let flat = query(&fleet.coordinator, request.clone()).await.unwrap();
            assert_eq!(flat.groups.len(), 4, "{name}");
            for (tree, shards) in &trees.roots {
                let through = query(&over(&fleet, shards), request.clone())
                    .await
                    .unwrap_or_else(|status| panic!("{name} {tree}: {status:?}"));
                assert_eq!(through.groups, flat.groups, "{name} {tree} {order:?}");
                assert_eq!(through.hits, flat.hits, "{name} {tree} {order:?}");
            }
        }
    }
}

/// No child holds more chunks of a document than the cap, the relay's sum
/// does, and the refusal is the one the nodes give.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_document_over_the_cap_only_in_sum_is_refused_through_a_relay() {
    let fleet = start_fleet().await;
    let trees = trees(&fleet.addrs).await;
    let best = query(&fleet.coordinator, ask(&dense_leaf(&fleet.qvec), 0))
        .await
        .unwrap();
    let rows: Vec<usize> = best.groups[0]
        .hits
        .iter()
        .map(|hit| hit.doc_id as usize / SHARD_ROWS)
        .collect();
    let most = (0..SHARDS)
        .map(|shard| rows.iter().filter(|&&s| s == shard).count())
        .max()
        .unwrap();
    assert!(most < rows.len(), "the best document is on one shard");
    let request = QueryRequest {
        k: 1,
        document: document_mode(rows.len() as u32 - 1, DocumentChunkOrder::Score),
        ..ask(&dense_leaf(&fleet.qvec), 0)
    };
    let flat = query(&fleet.coordinator, request.clone())
        .await
        .unwrap_err();
    assert!(flat.message().contains("max_chunks_per_document"));
    for (tree, shards) in &trees.roots {
        let through = query(&over(&fleet, shards), request.clone())
            .await
            .unwrap_err();
        assert_eq!(through.code(), flat.code(), "{tree}");
        assert_eq!(through.message(), flat.message(), "{tree}");
    }
}

/// The route itself: the nodes' rows under the caller's view and filter, and
/// a version the next call can claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expand_parents_on_a_relay_lists_its_childrens_rows_under_the_claimed_version() {
    let fleet = start_fleet().await;
    let trees = trees(&fleet.addrs).await;
    let filter = |cel: &str| pipestream_search::cel::compile_filter(cel).unwrap();
    let mut request = ExpandParentsRequest {
        parent_ids: vec![103, (1 << 63) | 1, 100, 999],
        visibility: Some(DocumentVisibility {
            filter: filter("year < 30"),
        }),
        filter: filter("year >= 1"),
        max_rows_per_parent: 36,
        ..Default::default()
    };
    let expected: Vec<(u64, Vec<(u64, u32)>)> = request.parent_ids[..3]
        .iter()
        .map(|&parent| {
            let rows = (1..30).filter(|&row| key_of(row) == parent);
            let span = |row| parent_of(row).map_or(0, |_| span_of(row));
            (parent, rows.map(|row| (row as u64, span(row))).collect())
        })
        .collect();
    let (_, shards) = &trees.roots[1];
    let mut relay = NodeServiceClient::connect(shards[0].clone()).await.unwrap();
    for _ in 0..2 {
        let reply = relay
            .expand_parents(request.clone())
            .await
            .unwrap()
            .into_inner();
        let listed: Vec<(u64, Vec<(u64, u32)>)> = reply
            .parents
            .iter()
            .map(|p| {
                assert_eq!(p.admitted_rows as usize, p.rows.len());
                let rows = p.rows.iter().map(|r| (r.doc_id, r.span_start));
                (p.parent_id, rows.collect())
            })
            .collect();
        assert_eq!(listed, expected);
        assert_eq!((reply.slot_offset, reply.document_slots), (0, ROWS as u64));
        assert_eq!(reply.filter_columns_known, vec![true]);
        assert_eq!(reply.visibility_columns_known, vec![true]);
        // The second call claims the version the first one read.
        request.expected_stats_epoch = reply.stats_epoch;
        request.expected_stats_incarnation = reply.stats_incarnation;
    }
    let refusal = |request: ExpandParentsRequest, code: Code| {
        let mut relay = relay.clone();
        async move {
            let status = relay.expand_parents(request).await.unwrap_err();
            assert_eq!(status.code(), code, "{status:?}");
        }
    };
    let mut stale = request.clone();
    stale.expected_stats_epoch += 1;
    refusal(stale, Code::FailedPrecondition).await;
    let mut uncapped = request.clone();
    uncapped.max_rows_per_parent = 0;
    refusal(uncapped, Code::InvalidArgument).await;
    let mut repeated = request.clone();
    repeated.parent_ids.push(103);
    refusal(repeated, Code::InvalidArgument).await;
}

/// The groups of a partial answer: none complete, and no chunk of a shard
/// the answer lost.
fn check_partial(told: &str, answer: &QueryResponse, lost: impl Fn(u64) -> bool) {
    assert_eq!(answer.status, QueryStatus::Warn as i32, "{told}");
    assert!(!answer.issues.is_empty(), "{told}");
    assert!(answer.next_cursor.is_empty(), "{told}");
    assert!(!answer.groups.is_empty(), "{told}");
    for group in &answer.groups {
        assert!(!group.complete, "{told}: {group:?}");
        assert_eq!(group.document_chunks as usize, group.hits.len(), "{told}");
        assert!(group.hits.iter().all(|hit| !lost(hit.doc_id)), "{told}");
    }
}

/// A child a relay's scan went on without leaves the answer partial, though
/// the relay can still list every chunk. A child that fails the expansion
/// takes its relay out of the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_lost_below_a_relay_leaves_no_document_complete() {
    let fleet = shard_loss::fleet().await;
    let (a, _first) = relay_over(&[&fleet.addrs[0], &fleet.addrs[1]]).await;
    let (b, _second) = relay_over(&[&fleet.addrs[2]]).await;
    let root = CoordinatorServiceImpl::new(vec![a, b])
        .with_bm25(Some(fleet.analysis.clone()), Default::default());
    let ask = |partial| {
        let order = Some(DocumentChunkOrder::Score);
        shard_loss::request("dense", &fleet.qvec, 8, order, partial)
    };
    let whole = query(&root, ask(true)).await.unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    assert!(whole.groups.iter().all(|group| group.complete));
    let child = 1;
    let relayed_rows = 0..2 * SHARD_ROWS as u64;
    for (rpc, relay_lost) in [("SearchShard", false), ("ExpandParents", true)] {
        fleet.faults[child].refuse(rpc, Code::Unavailable);
        let partial = query(&root, ask(true)).await;
        let strict = query(&root, ask(false)).await;
        fleet.faults[child].heal();
        let partial = partial.unwrap_or_else(|status| panic!("{rpc}: {status:?}"));
        check_partial(rpc, &partial, |id| relay_lost && relayed_rows.contains(&id));
        assert_eq!(strict.unwrap_err().code(), Code::Unavailable, "{rpc}");
    }
    // A node that stays away fails the lineage read, which has no partial
    // form on a relay.
    fleet.faults[child].refuse("SearchShard", Code::Unavailable);
    fleet.faults[child].refuse("ResolveParents", Code::Unavailable);
    let away = query(&root, ask(true)).await;
    fleet.faults[child].heal();
    assert_eq!(away.unwrap_err().code(), Code::Unavailable);
}
