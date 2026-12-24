//! Reply checks and cross-shard totals of document-mode expansion.

use super::{ExpandMerge, ExpandedDocument};
use crate::pb::{ExpandParentsResponse, ExpandedParent, ExpandedRow};
use tonic::Code;

fn rows(ids: &[u64]) -> Vec<ExpandedRow> {
    ids.iter()
        .map(|&doc_id| ExpandedRow {
            doc_id,
            span_start: (doc_id * 10) as u32,
        })
        .collect()
}

fn parent(parent_id: u64, admitted_rows: u32, ids: &[u64]) -> ExpandedParent {
    ExpandedParent {
        parent_id,
        admitted_rows,
        rows: rows(ids),
    }
}

fn reply(
    slot_offset: u64,
    document_slots: u64,
    parents: Vec<ExpandedParent>,
) -> ExpandParentsResponse {
    ExpandParentsResponse {
        parents,
        slot_offset,
        document_slots,
        ..Default::default()
    }
}

fn refusal(merge: &mut ExpandMerge, shard: usize, response: ExpandParentsResponse) -> String {
    let status = merge.add(shard, &response).unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    status.message().to_string()
}

#[test]
fn a_parent_split_over_two_shards_comes_back_whole_and_sorted() {
    let mut merge = ExpandMerge::new(&[7, 8], 4);
    merge
        .add(1, &reply(100, 100, vec![parent(7, 2, &[150, 160])]))
        .unwrap();
    merge
        .add(
            0,
            &reply(0, 100, vec![parent(7, 1, &[5]), parent(8, 1, &[6])]),
        )
        .unwrap();
    let page = merge.finish(&[7, 8], true).unwrap();
    assert!(page.whole && page.answered(6) && !page.answered(10_000));
    let documents = page.documents;
    assert_eq!(
        documents[&7],
        ExpandedDocument {
            chunks: vec![(5, 50), (150, 1500), (160, 1600)]
        }
    );
    assert_eq!(documents[&8].chunks, vec![(6, 60)]);
}

#[test]
fn a_parent_with_no_admitted_rows_anywhere_is_an_empty_document() {
    let mut merge = ExpandMerge::new(&[7, 9], 4);
    merge
        .add(0, &reply(0, 100, vec![parent(7, 1, &[5])]))
        .unwrap();
    let documents = merge.finish(&[7, 9], true).unwrap().documents;
    assert!(documents[&9].chunks.is_empty());
}

#[test]
fn the_cap_is_checked_on_the_total_so_every_layout_refuses_alike() {
    // Two shards each hold 3 rows of parent 7: neither exceeds the cap of 4
    // alone, the total of 6 does.
    let mut merge = ExpandMerge::new(&[7], 4);
    merge
        .add(0, &reply(0, 100, vec![parent(7, 3, &[1, 2, 3])]))
        .unwrap();
    merge
        .add(1, &reply(100, 100, vec![parent(7, 3, &[101, 102, 103])]))
        .unwrap();
    let status = merge.finish(&[7], true).unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(
        status.message().contains("parent 7 has 6 admitted chunks"),
        "{status:?}"
    );
    assert!(
        status.message().contains("max_chunks_per_document (4)"),
        "{status:?}"
    );
    // One shard holding all six reports its count without rows.
    let mut merge = ExpandMerge::new(&[7], 4);
    merge
        .add(0, &reply(0, 100, vec![parent(7, 6, &[])]))
        .unwrap();
    assert!(merge
        .finish(&[7], true)
        .unwrap_err()
        .message()
        .contains("parent 7 has 6 admitted chunks"));
}

#[test]
fn a_reply_naming_an_unrequested_parent_is_refused() {
    let mut merge = ExpandMerge::new(&[7], 4);
    let message = refusal(&mut merge, 0, reply(0, 100, vec![parent(8, 1, &[1])]));
    assert!(message.contains("unrequested parent"), "{message}");
}

#[test]
fn a_reply_listing_a_parent_twice_is_refused() {
    let mut merge = ExpandMerge::new(&[7], 4);
    let message = refusal(
        &mut merge,
        0,
        reply(0, 100, vec![parent(7, 1, &[1]), parent(7, 1, &[2])]),
    );
    assert!(message.contains("listed a parent twice"), "{message}");
}

#[test]
fn a_reply_whose_rows_disagree_with_its_count_is_refused() {
    for bad in [
        parent(7, 2, &[1]),    // fewer rows than counted
        parent(7, 1, &[1, 2]), // more rows than counted
        parent(7, 5, &[1]),    // over the cap must list none
        parent(7, 0, &[]),     // a listed parent has at least one row
    ] {
        let mut merge = ExpandMerge::new(&[7], 4);
        let message = refusal(&mut merge, 0, reply(0, 100, vec![bad]));
        assert!(
            message.contains("rows against a count") || message.contains("no admitted rows"),
            "{message}"
        );
    }
}

#[test]
fn rows_outside_the_shard_or_out_of_order_are_refused() {
    let mut merge = ExpandMerge::new(&[7], 4);
    let message = refusal(&mut merge, 0, reply(100, 100, vec![parent(7, 1, &[99])]));
    assert!(message.contains("outside its shard's slots"), "{message}");
    let mut merge = ExpandMerge::new(&[7], 4);
    let message = refusal(&mut merge, 0, reply(0, 100, vec![parent(7, 2, &[3, 2])]));
    assert!(message.contains("strictly ascending"), "{message}");
    let mut merge = ExpandMerge::new(&[7], 4);
    let message = refusal(&mut merge, 0, reply(0, 100, vec![parent(7, 2, &[3, 3])]));
    assert!(message.contains("strictly ascending"), "{message}");
}

#[test]
fn a_row_claimed_by_two_shards_is_refused() {
    let mut merge = ExpandMerge::new(&[7], 4);
    merge
        .add(0, &reply(0, 100, vec![parent(7, 1, &[5])]))
        .unwrap();
    let message = refusal(&mut merge, 1, reply(0, 100, vec![parent(7, 1, &[5])]));
    assert!(message.contains("duplicate row ownership"), "{message}");
}
