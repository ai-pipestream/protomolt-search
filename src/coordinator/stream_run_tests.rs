//! Collector and stream completion invariants.

use super::*;

fn row_bytes(rows: &[(u64, f32)]) -> Vec<u8> {
    rows.iter()
        .flat_map(|(id, score)| id.to_le_bytes().into_iter().chain(score.to_le_bytes()))
        .collect()
}

fn parent_bytes(rows: &[(u64, f32, u64)]) -> Vec<u8> {
    rows.iter()
        .flat_map(|(id, score, parent)| {
            id.to_le_bytes()
                .into_iter()
                .chain(score.to_le_bytes())
                .chain(parent.to_le_bytes())
        })
        .collect()
}

#[test]
fn row_collector_keeps_negative_boundary_ties_and_deduplicates_per_shard() {
    let mut rows = RowCollector::new(2);
    let update = rows
        .batch(1, &row_bytes(&[(8, -2.0), (9, -3.0)]), 2)
        .unwrap();
    assert!(update.full);
    assert_eq!(update.kth, Some(-3.0));
    rows.batch(0, &row_bytes(&[(4, -3.0)]), 2).unwrap();
    // A duplicate cannot rewrite the score or evict a different row.
    let duplicate = rows.batch(0, &row_bytes(&[(4, 100.0)]), 2).unwrap();
    assert_eq!(duplicate.kth, Some(-3.0));
    let hits = rows.finish();
    assert_eq!(
        hits.iter()
            .map(|h| (h.shard, h.vector_id, h.score))
            .collect::<Vec<_>>(),
        vec![(1, 8, -2.0), (0, 4, -3.0)]
    );
}

#[test]
fn repeated_copies_of_one_row_neither_fill_the_heap_nor_publish_a_floor() {
    let mut rows = RowCollector::new(4);
    let spam = rows.batch(0, &row_bytes(&[(42, 100.0); 8]), 4).unwrap();
    assert!(!spam.full);
    assert_eq!(spam.kth, None);
    let mut completion = StreamCompletion::new(2, None, None);
    assert!(completion.batch(spam).is_none());
    assert_eq!(completion.floors_sent, 0);
    assert_eq!(rows.finish().len(), 1);
}

#[test]
fn parent_collector_preserves_cross_shard_chunks_and_final_floor_ties() {
    let mut parents = ParentCollector::new(2);
    let first = parents
        .batch(
            0,
            &parent_bytes(&[(5, -2.0, 100), (9, -5.0, 100), (6, -3.0, 200)]),
            2,
        )
        .unwrap();
    assert_eq!(first.kth, Some(-3.0));
    let second = parents
        .batch(1, &parent_bytes(&[(2, -2.0, 100), (3, -1.0, 300)]), 2)
        .unwrap();
    assert_eq!(second.kth, Some(-2.0));
    // A duplicate chunk cannot rewrite its parent's best score or the floor.
    let duplicate = parents
        .batch(1, &parent_bytes(&[(3, 99.0, 300)]), 2)
        .unwrap();
    assert_eq!(duplicate.kth, None);
    let (hits, groups, floor) = parents.finish(2);
    assert_eq!(floor.to_bits(), (-2.0_f32).next_down().to_bits());
    assert_eq!(
        hits.iter()
            .map(|h| (h.parent_id, h.vector_id, h.score))
            .collect::<Vec<_>>(),
        vec![(300, 3, -1.0), (100, 2, -2.0)]
    );
    assert_eq!(
        groups[1]
            .chunks
            .iter()
            .map(|h| h.vector_id)
            .collect::<Vec<_>>(),
        vec![2, 5]
    );
}

#[test]
fn shared_floor_never_rises_above_a_signed_boundary_or_moves_backwards() {
    let mut completion = StreamCompletion::new(2, None, None);
    let first = completion
        .batch(BatchUpdate {
            full: true,
            kth: Some(-8.0),
        })
        .unwrap();
    assert_eq!(first.to_bits(), (-8.0_f32).next_down().to_bits());
    assert!(first < -8.0);
    assert!(completion
        .batch(BatchUpdate {
            full: true,
            kth: Some(-9.0)
        })
        .is_none());
    assert!(completion
        .batch(BatchUpdate {
            full: true,
            kth: Some(-8.0)
        })
        .is_none());
    assert!(completion
        .batch(BatchUpdate {
            full: false,
            kth: Some(1.0)
        })
        .is_none());
    let second = completion
        .batch(BatchUpdate {
            full: true,
            kth: Some(-2.0),
        })
        .unwrap();
    assert_eq!(second.to_bits(), (-2.0_f32).next_down().to_bits());
    assert_eq!(completion.floors_sent, 2);
    let mut seeded = StreamCompletion::new(2, None, Some(-1.0));
    assert!(seeded
        .batch(BatchUpdate {
            full: true,
            kth: Some(-2.0)
        })
        .is_none());
    assert_eq!(seeded.last_floor, -1.0);
}

#[test]
fn collectors_reject_the_other_wire_record_width() {
    assert!(RowCollector::new(1)
        .batch(0, &parent_bytes(&[(1, 2.0, 3)]), 1)
        .is_err());
    assert!(ParentCollector::new(1)
        .batch(0, &row_bytes(&[(1, 2.0)]), 1)
        .is_err());
}

fn valid_identity_limits() -> crate::pb::StreamIdentityLimits {
    crate::pb::StreamIdentityLimits {
        max_rows: 10,
        max_response_bytes: 1024,
        timeout_ms: 100,
    }
}

#[test]
fn empty_stream_fleets_fail_without_creating_a_zero_capacity_channel() {
    let coordinator = CoordinatorServiceImpl::new(Vec::new());
    let filters = RequestFilters::default();
    let error = coordinator
        .open_stream_fanout("empty", &[1.0], None, Some(1), false, &filters)
        .err()
        .expect("an empty legacy fleet must return an error instead of panicking");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(error.message(), "no shard nodes configured");
    for limits in [None, Some(valid_identity_limits())] {
        let query = StreamOpen::new("empty", &[1.0], None, Some(1), false, &filters, limits)
            .expect("valid stream inputs");
        let error = coordinator
            .open_stream_context(query)
            .err()
            .expect("empty fleet");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(error.message(), "no shard nodes configured");
    }
}

#[test]
fn stream_open_rejects_nan_before_channels_or_network_setup() {
    let coordinator = CoordinatorServiceImpl::new(vec!["not a valid node URI".into()]);
    let filters = RequestFilters::default();
    let error = StreamOpen::new(
        "invalid",
        &[1.0],
        Some(f32::NAN),
        Some(1),
        false,
        &filters,
        None,
    )
    .and_then(|open| coordinator.open_stream_context(open))
    .err()
    .expect("NaN must fail without a Tokio runtime or a network connection");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), "initial_floor must not be NaN");
    assert!(coordinator.links.lock().unwrap().is_empty());
    for floor in [f32::NEG_INFINITY, -2.0, 0.0, f32::INFINITY] {
        assert!(
            StreamOpen::new("valid", &[1.0], Some(floor), Some(1), false, &filters, None).is_ok()
        );
    }
}

#[test]
fn stream_open_refuses_invalid_identity_budgets_before_network_setup() {
    let coordinator = CoordinatorServiceImpl::new(vec!["not a valid node URI".into()]);
    let filters = RequestFilters::default();
    let valid = valid_identity_limits();
    for limits in [
        crate::pb::StreamIdentityLimits {
            max_rows: 0,
            ..valid
        },
        crate::pb::StreamIdentityLimits {
            max_rows: 1_000_001,
            ..valid
        },
        crate::pb::StreamIdentityLimits {
            max_response_bytes: 0,
            ..valid
        },
        crate::pb::StreamIdentityLimits {
            max_response_bytes: 64 * 1024 * 1024 + 1,
            ..valid
        },
        crate::pb::StreamIdentityLimits {
            timeout_ms: 0,
            ..valid
        },
        crate::pb::StreamIdentityLimits {
            timeout_ms: 60_001,
            ..valid
        },
    ] {
        let error = StreamOpen::new(
            "invalid",
            &[1.0],
            None,
            Some(1),
            false,
            &filters,
            Some(limits),
        )
        .and_then(|open| coordinator.open_stream_context(open))
        .err()
        .expect("invalid identity limits must fail before opening a channel");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().starts_with("identity limits require"));
    }
    assert!(coordinator.links.lock().unwrap().is_empty());
}

#[test]
fn stream_open_refuses_identity_exchange_on_collapsed_streams() {
    let coordinator = CoordinatorServiceImpl::new(vec!["not a valid node URI".into()]);
    let filters = RequestFilters::default();
    let error = StreamOpen::new(
        "invalid",
        &[1.0],
        None,
        Some(1),
        true,
        &filters,
        Some(valid_identity_limits()),
    )
    .and_then(|open| coordinator.open_stream_context(open))
    .err()
    .expect("collapse cannot opt into the row identity protocol");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "collapse streams do not support identity limits"
    );
    assert!(coordinator.links.lock().unwrap().is_empty());
}
