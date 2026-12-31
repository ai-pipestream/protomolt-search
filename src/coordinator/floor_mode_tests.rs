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

/// A request that turns pruning on without a mode runs SEEDED_CAP, or
/// LOCAL_ONLY where a seeded cap cannot run, and says why; a named mode and
/// a request that does not prune stay as they are.
#[test]
fn a_pruning_request_without_a_mode_runs_seeded_cap_where_it_can() {
    use FloorPruneMode::{LocalOnly, SeededCap, Unspecified};
    use FloorPruneModeChoice as Choice;
    let on = SearchRequest {
        floor_prune: Some(true),
        ..Default::default()
    };
    let tuned_only = SearchRequest {
        floor_greediness_ppm: Some(500_000),
        ..Default::default()
    };
    let clamp_only = SearchRequest {
        floor_clamp_min: Some(4),
        ..Default::default()
    };
    let collapse = SearchRequest {
        collapse_parents: true,
        ..on.clone()
    };
    let named = SearchRequest {
        floor_prune_mode: LocalOnly as i32,
        ..on.clone()
    };
    let off = SearchRequest {
        floor_prune: Some(false),
        ..Default::default()
    };
    let cases = [
        (&on, false, SeededCap, Choice::Default),
        (&tuned_only, false, SeededCap, Choice::Default),
        (&clamp_only, false, SeededCap, Choice::Default),
        (&collapse, false, LocalOnly, Choice::LocalForCollapse),
        (&on, true, LocalOnly, Choice::LocalForExactScan),
        (&named, false, LocalOnly, Choice::Named),
        (&off, false, Unspecified, Choice::Unspecified),
        (
            &SearchRequest::default(),
            false,
            Unspecified,
            Choice::Unspecified,
        ),
    ];
    for (i, (req, exact, mode, choice)) in cases.into_iter().enumerate() {
        let mut filters = RequestFilters {
            floor_prune: req.floor_prune,
            floor_prune_mode: FloorPruneMode::try_from(req.floor_prune_mode).unwrap(),
            ..Default::default()
        };
        assert_eq!(
            choose_floor_mode(req, &mut filters, exact),
            choice,
            "case {i}"
        );
        assert_eq!(filters.floor_prune_mode, mode, "case {i}");
        assert_eq!(prunes(req), choice != Choice::Unspecified, "case {i}");
        if prunes(req) {
            assert_eq!(filters.floor_prune, Some(true), "case {i}");
            assert!(check_floor_mode(&filters, exact).is_ok(), "case {i}");
        }
    }
}

/// A seed depth goes with a seeded cap: by name, or by pruning that names no
/// mode and so runs one. Where that default falls to LOCAL_ONLY, the depth
/// would be read by nothing, and the request is refused.
#[test]
fn a_seed_depth_is_refused_where_pruning_runs_local_only() {
    let req = SearchRequest {
        floor_prune: Some(true),
        seed_depth_percent: Some(200),
        ..Default::default()
    };
    for (exact, refused) in [(false, false), (true, true)] {
        let mut filters = RequestFilters {
            floor_prune: Some(true),
            seed_depth_percent: Some(200),
            ..Default::default()
        };
        choose_floor_mode(&req, &mut filters, exact);
        let checked = check_floor_mode(&filters, exact);
        assert_eq!(checked.is_err(), refused, "exact {exact}: {checked:?}");
        if let Err(status) = checked {
            assert!(status.message().contains("seed_depth_percent"), "{status}");
        }
    }
}
