//! What a shard says of its vectors in every scan it answers.

use super::*;

fn holds_none(index: Option<crate::vector::VectorIndex>) -> bool {
    let mut store = crate::postings::Bm25Store::new();
    let body = crate::postings::AnalyzedDoc::body(vec![("word".into(), 1, vec![(0, 4)])], 1);
    store.add_document(0, "word".into(), body);
    let config = crate::harness::stated_embedding(crate::harness::TEST_MODEL, 16);
    let node = NodeServiceImpl::new(index, config).with_bm25(Some(Bm25Shard::Building(store)));
    let guard = read_shard(&node.state);
    guard.holds_no_vectors()
}

#[test]
fn a_shard_with_a_vector_never_says_that_it_holds_none() {
    let backend = crate::vector::EMBEDDED_TURBOVEC;
    let empty = || crate::vector::VectorIndex::create(backend, 16, 4).unwrap();
    let mut one = empty();
    one.add(&[0.25; 16], 16).unwrap();
    assert!(!holds_none(Some(one)));
    assert!(holds_none(Some(empty())));
    assert!(holds_none(None));
}
