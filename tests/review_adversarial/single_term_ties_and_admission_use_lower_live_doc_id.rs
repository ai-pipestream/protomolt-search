//! Moved from `review_adversarial.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[test]
fn single_term_ties_and_admission_use_lower_live_doc_id() {
    let mut idx = SpladeFieldIndex::default();
    for (d, x) in (0..300).map(|d| (d, [("x".into(), 10)])) {
        idx.insert_doc(d, 1.0_f32.to_bits(), &x).unwrap();
    }
    let (hits, _) = idx
        .score_top_k(&[("x".into(), 1.0)], 0.0, 3, |d| d >= 2)
        .unwrap();
    assert_eq!(hits, vec![(2, 10.0), (3, 10.0), (4, 10.0)]);
}
