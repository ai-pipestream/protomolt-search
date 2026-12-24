//! What leaves a document-mode page with a shard lost by expansion.

use super::leave_out_lost_rows;
use crate::coordinator::ExpandedPage;
use crate::pb::{QueryGroup, QueryHit};

fn hit(doc_id: u64, rank: u32) -> QueryHit {
    QueryHit {
        doc_id,
        rank,
        ..Default::default()
    }
}

fn group(ids: &[u64]) -> QueryGroup {
    QueryGroup {
        hits: ids.iter().map(|&id| hit(id, 1)).collect(),
        ..Default::default()
    }
}

/// Only the shard holding slots 0..100 answered.
fn page() -> ExpandedPage {
    ExpandedPage {
        answered: vec![(0, 100)],
        whole: false,
        ..Default::default()
    }
}

#[test]
fn a_lost_shards_rows_leave_every_document_and_its_own_documents_leave_the_page() {
    // Document 11 is led by the lost shard though it has a chunk elsewhere;
    // document 12 is led by the shard that answered and has one lost chunk.
    let mut hits = vec![hit(105, 1), hit(3, 2), hit(9, 3)];
    let mut groups = vec![group(&[105, 4]), group(&[3, 101, 5]), group(&[9])];
    let mut parents = vec![11, 12, 13];
    leave_out_lost_rows(&page(), &mut hits, &mut groups, &mut parents).unwrap();
    assert_eq!(parents, vec![12, 13]);
    let kept: Vec<(u64, u32)> = hits.iter().map(|h| (h.doc_id, h.rank)).collect();
    assert_eq!(kept, vec![(3, 1), (9, 2)], "ranks close up");
    let rows: Vec<Vec<u64>> = groups
        .iter()
        .map(|g| g.hits.iter().map(|h| h.doc_id).collect())
        .collect();
    assert_eq!(rows, vec![vec![3, 5], vec![9]]);
}

#[test]
fn representatives_that_do_not_match_their_groups_are_refused() {
    for mut hits in [vec![hit(4, 1)], vec![]] {
        let mut groups = vec![group(&[3])];
        let status =
            leave_out_lost_rows(&page(), &mut hits, &mut groups, &mut vec![11]).unwrap_err();
        assert_eq!(status.code(), tonic::Code::Internal);
    }
}
