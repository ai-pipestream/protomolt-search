//! The relay's merge of its children's document expansions.

use super::merge_expansions;
use crate::pb::{ExpandParentsRequest, ExpandParentsResponse, ExpandedParent, ExpandedRow};
use tonic::{Code, Status};

const CAP: u32 = 3;

fn request(cel: Option<&str>) -> ExpandParentsRequest {
    ExpandParentsRequest {
        parent_ids: vec![8, 7, 9],
        filter: cel.and_then(|cel| crate::cel::compile_filter(cel).unwrap()),
        max_rows_per_parent: CAP,
        ..Default::default()
    }
}

/// A parent with these rows, listed as a node lists them under [`CAP`].
fn parent(parent_id: u64, ids: &[u64]) -> ExpandedParent {
    let rows = ids.iter().map(|&doc_id| ExpandedRow {
        doc_id,
        span_start: (doc_id * 10) as u32,
    });
    ExpandedParent {
        parent_id,
        admitted_rows: ids.len() as u32,
        rows: rows.collect(),
    }
}

/// The reply of a child that owns the ten slots from `slot_offset`.
fn reply(slot_offset: u64, parents: Vec<ExpandedParent>) -> ExpandParentsResponse {
    ExpandParentsResponse {
        parents,
        slot_offset,
        document_slots: 10,
        ..Default::default()
    }
}

fn merge(shares: &[ExpandParentsResponse]) -> Result<ExpandParentsResponse, Status> {
    let children: Vec<String> = (0..shares.len()).map(|i| format!("child-{i}")).collect();
    let shares: Vec<_> = shares.iter().cloned().enumerate().collect();
    merge_expansions(&request(None), &children, &shares)
}

/// The merge over three children for a request that goes on without
/// `left_out`.
fn merge_without(
    left_out: &str,
    shares: &[(usize, ExpandParentsResponse)],
) -> Result<ExpandParentsResponse, Status> {
    let children: Vec<String> = (0..3).map(|i| format!("child-{i}")).collect();
    let request = ExpandParentsRequest {
        left_out: vec![left_out.to_string()],
        ..request(None)
    };
    merge_expansions(&request, &children, shares)
}

fn refused(shares: &[ExpandParentsResponse], needle: &str) {
    let status = merge(shares).unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert!(status.message().contains(needle), "{needle}: {status:?}");
}

#[test]
fn a_document_split_over_two_children_is_one_parent_of_one_shard() {
    let merged = merge(&[
        reply(10, vec![parent(7, &[12, 15])]),
        reply(0, vec![parent(7, &[3]), parent(8, &[4])]),
    ])
    .unwrap();
    // Request order, rows ascending, and no entry for a parent without rows.
    assert_eq!(
        merged.parents,
        vec![parent(8, &[4]), parent(7, &[3, 12, 15])]
    );
    assert_eq!((merged.slot_offset, merged.document_slots), (0, 20));
}

#[test]
fn a_sum_over_the_cap_keeps_its_count_and_lists_no_rows() {
    let merged = merge(&[
        reply(0, vec![parent(7, &[1, 2]), parent(8, &[4])]),
        reply(10, vec![parent(7, &[12, 15])]),
    ])
    .unwrap();
    let over = ExpandedParent {
        parent_id: 7,
        admitted_rows: 4,
        rows: Vec::new(),
    };
    assert_eq!(merged.parents, vec![parent(8, &[4]), over.clone()]);
    // A child already over the cap lists none of its own.
    let merged = merge(&[reply(0, vec![over]), reply(10, vec![parent(7, &[12, 15])])]).unwrap();
    assert_eq!(merged.parents[0].admitted_rows, 6);
    assert!(merged.parents[0].rows.is_empty());
}

#[test]
fn a_childs_malformed_reply_is_refused_and_names_the_child() {
    let good = reply(0, vec![parent(7, &[3])]);
    let mut miscounted = parent(7, &[12, 15]);
    miscounted.admitted_rows = 3;
    for (bad, needle) in [
        (vec![parent(5, &[12])], "unrequested parent"),
        (vec![parent(7, &[12]), parent(7, &[13])], "a parent twice"),
        (vec![miscounted], "2 rows against a count of 3"),
        (vec![parent(7, &[15, 12])], "not strictly ascending"),
        (vec![parent(7, &[3])], "outside its shard's slots"),
    ] {
        let shares = [good.clone(), reply(10, bad)];
        refused(&shares, needle);
        refused(&shares, "relay child 1 (child-1)");
    }
}

#[test]
fn children_whose_slots_overlap_or_leave_a_gap_are_refused() {
    let first = reply(0, vec![parent(7, &[5])]);
    refused(
        &[first.clone(), reply(5, vec![parent(7, &[5])])],
        "duplicate row ownership",
    );
    refused(&[first.clone(), reply(5, Vec::new())], "overlaps");
    refused(&[first.clone(), reply(12, Vec::new())], "leaves a gap");
    refused(&[], "no children");
}

#[test]
fn a_node_left_out_leaves_its_slots_as_a_gap() {
    let first = (0, reply(0, vec![parent(7, &[3])]));
    let last = (2, reply(20, vec![parent(7, &[22])]));
    let merged = merge_without("child-1", &[first.clone(), last.clone()]).unwrap();
    assert_eq!(merged.parents, vec![parent(7, &[3, 22])]);
    assert_eq!((merged.slot_offset, merged.document_slots), (0, 30));
    // The gap is below a child that answered.
    let short = ExpandParentsResponse {
        document_slots: 5,
        ..reply(10, Vec::new())
    };
    let merged = merge_without("grandchild", &[first.clone(), (1, short), last]).unwrap();
    assert_eq!((merged.slot_offset, merged.document_slots), (0, 30));
    // The children asked still may not overlap, and go by their own index.
    let status = merge_without("child-1", &[first, (2, reply(5, Vec::new()))]).unwrap_err();
    assert!(
        status.message().contains("overlaps child 2 (child-2)"),
        "{status:?}"
    );
}

#[test]
fn a_column_one_child_knows_is_known() {
    let request = request(Some("year > 3 && court == 'scotus'"));
    let children = ["a".to_string(), "b".to_string()];
    let knowing = |offset, known: &[bool]| ExpandParentsResponse {
        filter_columns_known: known.to_vec(),
        ..reply(offset, Vec::new())
    };
    let shares = [
        (0, knowing(0, &[true, false])),
        (1, knowing(10, &[false, false])),
    ];
    let merged = merge_expansions(&request, &children, &shares).unwrap();
    assert_eq!(merged.filter_columns_known, vec![true, false]);
    // A child that answers for another number of leaves read another filter.
    let shares = [(0, knowing(0, &[true, false])), (1, knowing(10, &[true]))];
    assert!(merge_expansions(&request, &children, &shares).is_err());
}
