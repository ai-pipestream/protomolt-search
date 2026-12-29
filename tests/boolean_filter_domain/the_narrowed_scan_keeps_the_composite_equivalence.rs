//! Moved from `boolean_filter_domain.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

/// The composite AND route (no bitmap route) and the boolean route
/// agree under the narrowed scan, the flat-versus-relay equivalence the
/// pushdown tests pin for the whole-shard scan.
#[allow(clippy::await_holding_lock)] // the guard serializes the counter windows
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_narrowed_scan_keeps_the_composite_equivalence() {
    let fleet = fleet("relay").await;
    let c = &fleet.coordinator;
    let _guard = SCAN_MODE.lock().unwrap();
    let common = vocab()[0].clone();
    let flat = SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: SelectionOperator::And as i32,
            clauses: vec![lexical("l", &common), cel("y", "year >= 1950")],
            scoring: None,
        })),
    };
    let relay = boolean(
        vec![lexical("l", &common), cel("y", "year >= 1950")],
        vec![],
        vec![],
        0,
        None,
    );
    let flat = query(c, request(flat, 50)).await;
    let relay = query(c, request(relay, 50)).await;
    assert_eq!(signature(&flat).0.len(), signature(&relay).0.len());
    let flat_ids: Vec<u64> = flat.hits.iter().map(|h| h.doc_id).collect();
    let relay_ids: Vec<u64> = relay.hits.iter().map(|h| h.doc_id).collect();
    assert_eq!(flat_ids, relay_ids);
    fleet.stop();
}
