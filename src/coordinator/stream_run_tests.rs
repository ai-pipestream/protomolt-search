//! Collector and stream completion invariants.

use super::*;
use crate::pb::StreamSearchBatch;

fn row_bytes(rows: &[(u64, f32)]) -> Vec<u8> {
    rows.iter()
        .flat_map(|(id, score)| id.to_le_bytes().into_iter().chain(score.to_le_bytes()))
        .collect()
}

fn row_batch(rows: &[(u64, f32)]) -> StreamSearchBatch {
    StreamSearchBatch {
        hits: row_bytes(rows),
        identities: Vec::new(),
        ..Default::default()
    }
}

fn identity(key: &[u8]) -> crate::pb::DocumentIdentity {
    crate::pb::DocumentIdentity {
        document_key: key.to_vec(),
        version: 1,
        chunk_ordinal: None,
    }
}

/// A batch that carries one identity per row; an empty key is a row
/// without one.
fn identified_batch(rows: &[(u64, f32, &[u8])]) -> StreamSearchBatch {
    let scored: Vec<(u64, f32)> = rows.iter().map(|(id, score, _)| (*id, *score)).collect();
    StreamSearchBatch {
        hits: row_bytes(&scored),
        identities: rows.iter().map(|(_, _, key)| identity(key)).collect(),
        ..Default::default()
    }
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
    let mut rows = RowCollector::new(2, false);
    let update = rows
        .batch(1, &row_batch(&[(8, -2.0), (9, -3.0)]), 2)
        .unwrap();
    assert!(update.full);
    assert_eq!(update.kth, Some(-3.0));
    rows.batch(0, &row_batch(&[(4, -3.0)]), 2).unwrap();
    // A duplicate cannot rewrite the score or evict a different row.
    let duplicate = rows.batch(0, &row_batch(&[(4, 100.0)]), 2).unwrap();
    assert_eq!(duplicate.kth, Some(-3.0));
    let (hits, identities) = rows.finish();
    assert!(identities.is_empty());
    assert_eq!(
        hits.iter()
            .map(|h| (h.shard, h.vector_id, h.score))
            .collect::<Vec<_>>(),
        vec![(1, 8, -2.0), (0, 4, -3.0)]
    );
}

#[test]
fn repeated_copies_of_one_row_neither_fill_the_heap_nor_publish_a_floor() {
    let mut rows = RowCollector::new(4, false);
    let spam = rows.batch(0, &row_batch(&[(42, 100.0); 8]), 4).unwrap();
    assert!(!spam.full);
    assert_eq!(spam.kth, None);
    let mut completion = StreamCompletion::new(2, |_| None, None);
    assert!(completion.batch(spam).is_none());
    assert_eq!(completion.floors_sent, 0);
    assert_eq!(rows.finish().0.len(), 1);
}

#[test]
fn a_held_row_keeps_the_identity_it_arrived_with_and_a_dropped_row_gives_it_up() {
    let mut rows = RowCollector::new(2, true);
    let first = identified_batch(&[(8, 0.5, b"doc-8"), (9, 0.4, b""), (7, 0.3, b"doc-7")]);
    rows.batch(1, &first, 2).unwrap();
    // A better row from another shard evicts row 9, the worst one held.
    rows.batch(0, &identified_batch(&[(3, 0.9, b"doc-3")]), 2)
        .unwrap();
    let (hits, identities) = rows.finish();
    assert_eq!(
        hits.iter()
            .map(|h| (h.shard, h.vector_id))
            .collect::<Vec<_>>(),
        vec![(0, 3), (1, 8)]
    );
    assert_eq!(identities.len(), 2, "only held rows keep an identity");
    assert_eq!(identities[&(0, 3)], Some(identity(b"doc-3")));
    assert_eq!(identities[&(1, 8)], Some(identity(b"doc-8")));
}

#[test]
fn a_row_without_an_imported_identity_is_held_as_having_none() {
    let mut rows = RowCollector::new(2, true);
    rows.batch(0, &identified_batch(&[(5, 0.5, b"")]), 2)
        .unwrap();
    let (_, identities) = rows.finish();
    assert_eq!(identities[&(0, 5)], None);
}

#[test]
fn a_batch_must_carry_one_identity_per_row_exactly_when_the_stream_asked_for_them() {
    let mut inline = RowCollector::new(2, true);
    let refused = |result: Result<BatchUpdate, Status>| result.err().expect("the batch is refused");
    let error = refused(inline.batch(0, &row_batch(&[(1, 0.5)]), 2));
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(
        error.message(),
        "shard 0 sent 0 identities with a batch that requires 1"
    );
    let mut plain = RowCollector::new(2, false);
    let unasked = identified_batch(&[(1, 0.5, b"doc-1")]);
    let error = refused(plain.batch(3, &unasked, 2));
    assert_eq!(
        error.message(),
        "shard 3 sent 1 identities with a batch that requires 0"
    );
    let mut invalid = identified_batch(&[(1, 0.5, b"doc-1")]);
    invalid.identities[0].version = 0;
    let error = refused(inline.batch(0, &invalid, 2));
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "shard 0 sent an invalid identity for row 1"
    );
}

fn summary_statuses(result: &StreamRunResult) -> Vec<i32> {
    result.summaries.iter().map(|s| s.status).collect()
}

#[test]
fn a_shard_the_fanout_went_on_without_is_summarized_by_the_rows_kept_from_it() {
    // Shard 0 is ruled out by the filter, shard 1 was lost before the
    // fan-out, shards 2 and 3 are lost during it, shard 4 completes.
    let left_out = |shard| match shard {
        0 => Some(QueryStatus::Success),
        1 => Some(QueryStatus::Failed),
        _ => None,
    };
    let mut completion = StreamCompletion::new(5, left_out, None);
    assert_eq!(completion.remaining, 3);
    assert!(!completion.scanning(0) && !completion.scanning(1));
    assert!(completion.scanning(2));
    let slow = || Status::deadline_exceeded("slow");
    completion.lose(2, slow(), Duration::from_millis(5));
    completion.lose(3, slow(), Duration::from_millis(5));
    assert!(!completion.scanning(2));
    let certified = StreamSearchSummary {
        status: QueryStatus::Success as i32,
        emitted: 9,
        ..Default::default()
    };
    completion.completed(4, certified.clone());
    assert_eq!(completion.remaining, 0);
    let result = completion.finish(StreamRunResult::empty(), &[0, 0, 2, 0, 9]);
    let (success, warn, failed) = (
        QueryStatus::Success as i32,
        QueryStatus::Warn as i32,
        QueryStatus::Failed as i32,
    );
    assert_eq!(
        summary_statuses(&result),
        vec![success, failed, warn, failed, success]
    );
    assert_eq!(result.summaries[4], certified);
    let abandoned = crate::pb::StreamEndReason::Abandoned as i32;
    assert_eq!(result.summaries[0].end_reason, 0);
    assert_eq!(result.summaries[2].end_reason, abandoned);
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
    let (hits, groups, floor, seen) = parents.finish(2);
    let mut seen: Vec<(u32, u64)> = seen.into_iter().collect();
    seen.sort_unstable();
    assert_eq!(seen, vec![(0, 5), (0, 6), (0, 9), (1, 2), (1, 3)]);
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
fn a_stream_claims_colocation_only_from_every_shard_it_consulted() {
    let certificate = || stand_in_summary(QueryStatus::Success);
    let proving = || StreamSearchSummary {
        parents_colocated: true,
        ..certificate()
    };
    let claims = |completion: StreamCompletion, shards: usize| {
        let kept = vec![0; shards];
        completion
            .finish(StreamRunResult::empty(), &kept)
            .parents_colocated
    };
    // Shard 1 is masked out: the summary synthesized for it is not an answer.
    let masked_out = |shard| (shard == 1).then_some(QueryStatus::Success);
    let mut masked = StreamCompletion::new(3, masked_out, None);
    masked.completed(0, proving());
    masked.completed(2, proving());
    assert!(claims(masked, 3));

    // A consulted shard that never sets the field proves nothing.
    let mut silent = StreamCompletion::new(2, |_| None, None);
    silent.completed(0, proving());
    silent.completed(1, certificate());
    assert!(!claims(silent, 2));

    // Neither does a shard the request already goes on without, nor one
    // the fan-out loses: an answer that lacks a shard claims nothing.
    let lost_before = |shard| (shard == 1).then_some(QueryStatus::Failed);
    let mut partial = StreamCompletion::new(2, lost_before, None);
    partial.completed(0, proving());
    assert!(!claims(partial, 2));
    let mut timed_out = StreamCompletion::new(2, |_| None, None);
    timed_out.completed(0, proving());
    timed_out.lose(1, Status::deadline_exceeded("slow"), Duration::ZERO);
    assert!(!claims(timed_out, 2));
}

#[test]
fn shared_floor_never_rises_above_a_signed_boundary_or_moves_backwards() {
    let mut completion = StreamCompletion::new(2, |_| None, None);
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
    let mut seeded = StreamCompletion::new(2, |_| None, Some(-1.0));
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
    let wide = StreamSearchBatch {
        hits: parent_bytes(&[(1, 2.0, 3)]),
        identities: Vec::new(),
        ..Default::default()
    };
    assert!(RowCollector::new(1, false).batch(0, &wide, 1).is_err());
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
    for limits in [None, Some(valid_identity_limits())] {
        let query = StreamOpen::new("empty", &[1.0], None, Some(1), false, &filters, limits)
            .expect("valid stream inputs");
        let error = coordinator
            .open_stream_context(query, None)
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
    .and_then(|open| coordinator.open_stream_context(open, None))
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
            timeout_ms: crate::query_status::MAX_TIMEOUT_MS + 1,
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
        .and_then(|open| coordinator.open_stream_context(open, None))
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
    .and_then(|open| coordinator.open_stream_context(open, None))
    .err()
    .expect("collapse cannot opt into the row identity protocol");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "collapse streams do not support identity limits"
    );
    assert!(coordinator.links.lock().unwrap().is_empty());
}

/// The rows of an opportunistic batch outscore everything held and still
/// take no place in the heap and raise no floor.
#[test]
fn an_opportunistic_batch_moves_neither_the_top_k_nor_the_floor() {
    let tagged = |rows: &[(u64, f32)]| StreamSearchBatch {
        opportunistic: true,
        ..row_batch(rows)
    };
    let mut rows = RowCollector::new(2, false);
    let mut completion = StreamCompletion::new(2, |_| None, None);
    // Enough tagged rows to fill the heap, before anything else arrived.
    let early = rows.batch(1, &tagged(&[(20, 0.9), (21, 0.8)]), 2).unwrap();
    assert!(completion.batch(early).is_none());
    let kth = rows.batch(0, &row_batch(&[(1, 0.5), (2, 0.4)]), 2).unwrap();
    assert_eq!(completion.batch(kth), Some(0.4f32.next_down()));
    let late = rows
        .batch(1, &tagged(&[(22, 0.7), (23, 0.4), (24, 0.3)]), 2)
        .unwrap();
    assert!(completion.batch(late).is_none());
    assert_eq!(completion.floors_sent, 1);
    let set_aside = rows.take_opportunistic();
    let ids: Vec<u64> = set_aside.iter().map(|(_, hit)| hit.vector_id).collect();
    assert_eq!(
        ids,
        [20, 21, 22, 23],
        "a row under the k-th best is dropped"
    );
    let held: Vec<u64> = rows.finish().0.iter().map(|hit| hit.vector_id).collect();
    assert_eq!(held, [1, 2]);
}

#[test]
fn an_opportunistic_batch_is_checked_like_any_other() {
    let mut rows = RowCollector::new(2, true);
    let unidentified = StreamSearchBatch {
        opportunistic: true,
        ..row_batch(&[(1, 0.5)])
    };
    assert!(rows.batch(0, &unidentified, 2).is_err());
    let identified = StreamSearchBatch {
        opportunistic: true,
        ..identified_batch(&[(1, 0.5, b"doc-1"), (2, 0.4, b"")])
    };
    rows.batch(0, &identified, 2).unwrap();
    let kept = rows.take_opportunistic();
    assert_eq!(kept[0].1.identity, Some(identity(b"doc-1")));
    assert_eq!(kept[1].1.identity, None);
}
