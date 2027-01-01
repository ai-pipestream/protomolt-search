//! The first depth an offer may name, and the depth a scan asked for one
//! goes on to once it is told the bar.

use super::*;
use crate::pb::StreamWidenOffer;

/// A start of `candidate_depth` rows whose offer names `first_depth`.
fn start(first_depth: Option<u32>, candidate_depth: u32) -> StartStreamSearch {
    StartStreamSearch {
        candidate_depth: Some(candidate_depth),
        widen_together: Some(StreamWidenOffer {
            max_wait_ms: 1_000,
            best_scores: 0,
            rows_before_bar: true,
            first_depth,
        }),
        ..Default::default()
    }
}

#[test]
fn a_first_depth_is_at_least_one_row_and_at_most_the_candidate_depth() {
    for first in [1, 250, 500] {
        assert!(
            check_widen_offer(&start(Some(first), 500)).is_ok(),
            "{first}"
        );
    }
    for first in [0, 501] {
        let refused = check_widen_offer(&start(Some(first), 500)).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{first}");
        assert!(refused.message().contains("first_depth"), "{refused}");
    }
}

/// A first beam walks to the first depth; once told the bar the walk goes
/// on to the depth of the request, not to the first depth it began with.
#[test]
fn a_scan_asked_for_a_first_depth_goes_on_to_the_depth_of_the_request() {
    let options = VectorSearchOptions::new().with_candidate_depth(500);
    assert_eq!(
        deepening(options, &start(Some(50), 500)).deepen_to,
        Some(500)
    );
    assert_eq!(deepening(options, &start(None, 500)).deepen_to, None);
}
