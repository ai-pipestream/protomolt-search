use super::*;

fn lineage(parent_id: u64, span_start: u32) -> Option<DocLineage> {
    Some(DocLineage {
        parent_id,
        group_id: 0,
        span_start,
        span_end: span_start + 1,
    })
}

/// Parent of each slot in the fixtures: `None` is a row without lineage.
const PARENTS: [Option<u64>; 8] = [
    Some(7),
    None,
    Some(3),
    Some(7),
    Some(u64::MAX),
    None,
    Some(3),
    Some(7),
];

fn fixture() -> Vec<Option<DocLineage>> {
    PARENTS
        .iter()
        .enumerate()
        .map(|(slot, parent)| parent.and_then(|p| lineage(p, slot as u32)))
        .collect()
}

#[test]
fn heap_column_lists_each_parents_rows_ascending() {
    let column = LineageColumn::from_rows(fixture());
    assert_eq!(column.parent_rows(7), &[0, 3, 7]);
    assert_eq!(column.parent_rows(3), &[2, 6]);
    assert_eq!(column.parent_rows(u64::MAX), &[4]);
    assert!(column.parent_rows(5).is_empty());
    assert_eq!(column.get(3).map(|l| l.span_start), Some(3));
    assert_eq!(column.get(1), None);
    assert_eq!(column.get(99), None);
}

#[test]
fn heap_column_skipped_slots_hold_no_lineage() {
    let mut column = LineageColumn::default();
    column.set(2, lineage(9, 0)).unwrap();
    column.set(5, lineage(9, 1)).unwrap();
    assert_eq!(column.as_slice().len(), 6);
    assert_eq!(column.as_slice().iter().flatten().count(), 2);
    assert_eq!(column.parent_rows(9), &[2, 5]);
}

#[test]
fn heap_column_refuses_a_used_slot_and_stays_unchanged() {
    let mut column = LineageColumn::default();
    column.set(1, lineage(9, 0)).unwrap();
    for slot in [0, 1] {
        let refusal = column.set(slot, lineage(4, 1)).unwrap_err();
        assert_eq!(refusal, format!("lineage slot {slot} already used"));
    }
    assert_eq!(column.as_slice().len(), 2);
    assert_eq!(column.parent_rows(9), &[1]);
    assert!(column.parent_rows(4).is_empty());
}

#[test]
fn sealed_index_matches_a_full_walk() {
    let rows = fixture();
    let index = ParentRows::build(rows.len(), |row| rows[row as usize]);
    let heap = LineageColumn::from_rows(rows.clone());
    for parent in [0, 3, 5, 7, u64::MAX] {
        let walked: Vec<u32> = (0..rows.len() as u32)
            .filter(|&row| rows[row as usize].is_some_and(|l| l.parent_id == parent))
            .collect();
        assert_eq!(
            index.parent_rows(parent),
            walked.as_slice(),
            "parent {parent}"
        );
        assert_eq!(
            heap.parent_rows(parent),
            walked.as_slice(),
            "parent {parent}"
        );
    }
}

#[test]
fn sealed_index_of_no_lineage_is_empty() {
    let index = ParentRows::build(4, |_| None);
    assert!(index.parent_rows(0).is_empty());
    let empty = ParentRows::build(0, |_| None);
    assert!(empty.parent_rows(7).is_empty());
}
