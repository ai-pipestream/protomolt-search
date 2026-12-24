use super::*;

fn asking(mode: FloorPruneMode, hops: Option<u32>) -> RequestFilters {
    RequestFilters {
        floor_prune: Some(true),
        floor_prune_mode: mode,
        max_opportunistic_hops: hops,
        ..Default::default()
    }
}

#[test]
fn a_floor_mode_is_refused_where_the_scan_cannot_serve_it() {
    use FloorPruneMode::{BoundedShared, LocalOnly, SeededCap};
    assert!(check_floor_mode(&asking(LocalOnly, None), true).is_ok());
    for (mode, hops, name) in [
        (SeededCap, None, "SEEDED_CAP"),
        (BoundedShared, Some(4), "BOUNDED_SHARED"),
    ] {
        assert!(check_floor_mode(&asking(mode, hops), false).is_ok());
        let refused = check_floor_mode(&asking(mode, hops), true).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
        assert!(refused.message().contains(name), "{refused}");
    }
    // Only a tagged row comes without its rerank candidate.
    let with_candidates = |mode, hops| RequestFilters {
        include_rerank_candidate: true,
        ..asking(mode, hops)
    };
    assert!(check_floor_mode(&with_candidates(SeededCap, None), false).is_ok());
    let refused = check_floor_mode(&with_candidates(BoundedShared, Some(4)), false);
    assert_eq!(refused.unwrap_err().code(), tonic::Code::InvalidArgument);
}
