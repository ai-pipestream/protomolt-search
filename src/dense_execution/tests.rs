use super::*;
use crate::pb::{
    DenseCoverage, DenseExecutionMode as Mode, DenseFilterRegimes, DenseFilterStrategy as Strategy,
    DensePrecisionRequest as Request, DenseQuery, DenseScorePrecision as Precision, DenseTechnique,
    DenseTermination,
};

fn turbovec() -> ProviderCaps {
    ProviderCaps {
        provider: "embedded-turbovec".into(),
        native: Precision::Quantized,
        exhaustive_scan: true,
        walks: false,
        enumerates: false,
        staged: false,
        patience: false,
        candidate_stream: true,
        floor_pruning: false,
        rows: 100,
    }
}

fn hnsw() -> ProviderCaps {
    ProviderCaps {
        provider: "hnsw".into(),
        native: Precision::Fp32,
        exhaustive_scan: false,
        walks: true,
        enumerates: true,
        staged: false,
        patience: true,
        candidate_stream: true,
        floor_pruning: true,
        rows: 100,
    }
}

fn request(mode: Mode, precision: Request) -> DenseRequest {
    DenseRequest {
        mode,
        precision,
        filter_strategy: Strategy::Default,
    }
}

fn plan(
    mode: Mode,
    precision: Request,
    caps: &ProviderCaps,
) -> Result<ResolvedDensePlan, DenseError> {
    resolve(request(mode, precision), caps)
}

#[test]
fn requests_name_a_mode_and_routing_only_where_the_caller_owns_it() {
    let query = |mode: Mode, strategy: Strategy| DenseQuery {
        execution_mode: mode as i32,
        filter_strategy: strategy as i32,
        ..Default::default()
    };
    assert!(parse_request(&query(Mode::Unspecified, Strategy::Default)).is_err());
    for retired in 1..=3 {
        let mut q = query(Mode::Balanced, Strategy::Default);
        q.execution_mode = retired;
        assert!(parse_request(&q).is_err(), "retired value {retired}");
    }
    assert!(parse_request(&query(Mode::Exhaustive, Strategy::Speed)).is_err());
    assert!(parse_request(&query(Mode::Auto, Strategy::EnumerateSmall)).is_err());
    let mut q = query(Mode::Fast, Strategy::Speed);
    q.precision = 9;
    assert!(parse_request(&q).is_err());
    let parsed = parse_request(&query(Mode::Balanced, Strategy::Speed)).unwrap();
    assert_eq!(parsed.filter_strategy, Strategy::Speed);
    assert_eq!(parsed.precision, Request::Auto);
}

#[test]
fn quantized_provider_matrix() {
    let caps = turbovec();
    let p = plan(Mode::Exhaustive, Request::Auto, &caps).unwrap();
    assert_eq!(
        (p.route, p.output_precision),
        (Route::NativeScan, Precision::Quantized)
    );
    let p = plan(Mode::Exhaustive, Request::Fp32, &caps).unwrap();
    assert_eq!(
        (p.route, p.selection_precision),
        (Route::Fp32AllRows, Precision::Fp32)
    );
    let p = plan(Mode::Balanced, Request::Fp32, &caps).unwrap();
    assert_eq!(p.route, Route::Fp32Pool);
    assert_eq!(p.selection_precision, Precision::Quantized);
    assert_eq!(p.output_precision, Precision::Fp32);
    assert!(!p.fallback_reason.is_empty());
    let p = plan(Mode::Balanced, Request::Quantized, &caps).unwrap();
    assert_eq!(
        (p.resolved_mode, p.route),
        (Mode::Exhaustive, Route::NativeScan)
    );
    assert!(p.fallback_reason.contains("same precision"));
    assert!(plan(Mode::Fast, Request::Auto, &caps).is_err());
    let p = plan(Mode::Auto, Request::Auto, &caps).unwrap();
    assert_eq!(
        (p.resolved_mode, p.route),
        (Mode::Exhaustive, Route::NativeScan)
    );
}

#[test]
fn graph_provider_matrix() {
    let caps = hnsw();
    assert!(plan(Mode::Exhaustive, Request::Quantized, &caps).is_err());
    let p = plan(Mode::Exhaustive, Request::Auto, &caps).unwrap();
    assert_eq!(
        (p.route, p.output_precision),
        (Route::EnumerateAll, Precision::Fp32)
    );
    let p = plan(Mode::Balanced, Request::Fp32, &caps).unwrap();
    assert_eq!((p.route, p.preset), (Route::Walk, Some(HNSW_BALANCED)));
    assert_eq!(p.filter_strategy, Strategy::EnumerateSmall);
    let p = plan(Mode::Fast, Request::Auto, &caps).unwrap();
    assert_eq!(
        (p.preset, p.filter_strategy),
        (Some(HNSW_FAST), Strategy::Speed)
    );
    let mut no_patience = caps.clone();
    no_patience.patience = false;
    assert!(plan(Mode::Fast, Request::Auto, &no_patience).is_err());
    let explicit = DenseRequest {
        filter_strategy: Strategy::Speed,
        ..request(Mode::Balanced, Request::Auto)
    };
    assert_eq!(
        resolve(explicit, &caps).unwrap().filter_strategy,
        Strategy::Speed
    );
    let p = plan(Mode::Auto, Request::Fp32, &caps).unwrap();
    assert_eq!(p.route, Route::EnumerateAll);
}

#[test]
fn quantized_walker_matrix() {
    let caps = ProviderCaps {
        provider: "fake-ann".into(),
        native: Precision::Quantized,
        exhaustive_scan: false,
        walks: true,
        enumerates: false,
        staged: false,
        patience: false,
        candidate_stream: true,
        floor_pruning: false,
        rows: 100,
    };
    assert!(plan(Mode::Exhaustive, Request::Auto, &caps).is_err());
    assert!(plan(Mode::Fast, Request::Auto, &caps).is_err());
    let p = plan(Mode::Balanced, Request::Auto, &caps).unwrap();
    assert_eq!(
        (p.route, p.output_precision),
        (Route::Walk, Precision::Quantized)
    );
    let p = plan(Mode::Balanced, Request::Fp32, &caps).unwrap();
    assert_eq!(
        (p.route, p.selection_precision),
        (Route::Fp32Pool, Precision::Quantized)
    );
    assert_eq!(p.pool_selection, DenseTechnique::HnswWalk);
    let mut outcome = planned_outcome(&p);
    stamp(&p, &evidence(), &mut outcome).unwrap();
    assert_eq!(outcome.coverage, DenseCoverage::CandidateSet as i32);
    assert_eq!(
        outcome.techniques[0].technique,
        DenseTechnique::HnswWalk as i32
    );
}

fn shards(consulted: u32, unwalked: u32, enumerated: u32) -> crate::pb::DenseSelectionEvidence {
    crate::pb::DenseSelectionEvidence {
        shards_consulted: consulted,
        shards_unwalked: unwalked,
        shards_enumerated: enumerated,
        parts: consulted,
        ..Default::default()
    }
}

fn evidence() -> Evidence {
    Evidence {
        shards: Some(shards(2, 2, 0)),
        requested: 101,
        returned: 10,
        rows: 100,
        ..Default::default()
    }
}

#[test]
fn exhaustive_receipts_certify_only_without_walks_or_early_stops() {
    let caps = hnsw();
    let p = plan(Mode::Exhaustive, Request::Auto, &caps).unwrap();
    let mut outcome = planned_outcome(&p);
    let mut e = evidence();
    assert!(
        stamp(&p, &e, &mut outcome).is_err(),
        "no enumeration reported"
    );
    e.regimes = Some(DenseFilterRegimes {
        enumerate: 2,
        ..Default::default()
    });
    assert!(
        stamp(&p, &e, &mut outcome).is_err(),
        "summed regimes cannot stand in for each shard's own report"
    );
    e.shards = Some(shards(2, 2, 2));
    stamp(&p, &e, &mut outcome).unwrap();
    assert_eq!(outcome.coverage, DenseCoverage::ExhaustiveCertified as i32);
    assert_eq!(outcome.termination, DenseTermination::Exhausted as i32);
    assert_eq!(
        outcome.techniques[0].technique,
        DenseTechnique::Fp32Scan as i32
    );
    for bad in [
        Evidence {
            patience_stopped: 1,
            ..e
        },
        Evidence {
            shards_finished_early: 1,
            ..e
        },
        Evidence {
            regimes: Some(DenseFilterRegimes {
                enumerate: 1,
                plain: 1,
                ..Default::default()
            }),
            ..e
        },
        Evidence {
            shards: Some(shards(2, 1, 1)),
            ..e
        },
        Evidence { shards: None, ..e },
    ] {
        assert!(stamp(&p, &bad, &mut planned_outcome(&p)).is_err());
    }
    let p = plan(Mode::Exhaustive, Request::Fp32, &turbovec()).unwrap();
    let short = Evidence {
        requested: 50,
        ..evidence()
    };
    assert!(stamp(&p, &short, &mut planned_outcome(&p)).is_err());
    let filled = Evidence {
        returned: 101,
        ..evidence()
    };
    assert!(
        stamp(&p, &filled, &mut planned_outcome(&p)).is_err(),
        "a scan that filled its depth may have missed appended rows"
    );
    let mut outcome = planned_outcome(&p);
    stamp(&p, &evidence(), &mut outcome).unwrap();
    assert_eq!(outcome.techniques.len(), 2, "mixed techniques stay listed");
}

#[test]
fn approximate_receipts_never_certify_and_report_termination() {
    let p = plan(Mode::Balanced, Request::Fp32, &turbovec()).unwrap();
    let mut outcome = planned_outcome(&p);
    stamp(&p, &evidence(), &mut outcome).unwrap();
    assert_eq!(outcome.coverage, DenseCoverage::CandidateSet as i32);
    assert_eq!(outcome.selection_precision, Precision::Quantized as i32);
    assert_eq!(outcome.output_precision, Precision::Fp32 as i32);
    let p = plan(Mode::Fast, Request::Auto, &hnsw()).unwrap();
    let mut outcome = planned_outcome(&p);
    let e = Evidence {
        regimes: Some(DenseFilterRegimes {
            enumerate: 1,
            filter_aware: 1,
            ..Default::default()
        }),
        patience_stopped: 1,
        ..evidence()
    };
    stamp(&p, &e, &mut outcome).unwrap();
    assert_eq!(outcome.coverage, DenseCoverage::CandidateSet as i32);
    assert_eq!(outcome.termination, DenseTermination::BudgetStopped as i32);
    assert_eq!(outcome.preset, "hnsw-fast-v1");
    assert!(!outcome.policy_qualified);
    let techniques: Vec<i32> = outcome.techniques.iter().map(|t| t.technique).collect();
    assert_eq!(
        techniques,
        vec![
            DenseTechnique::HnswWalk as i32,
            DenseTechnique::Fp32Scan as i32
        ]
    );
}

#[test]
fn staged_bit_planes_serve_balanced_without_certifying() {
    let caps = ProviderCaps {
        staged: true,
        ..turbovec()
    };
    let p = plan(Mode::Balanced, Request::Auto, &caps).unwrap();
    assert_eq!((p.route, p.resolved_mode), (Route::Staged, Mode::Balanced));
    assert!(p.fallback_reason.is_empty());
    let mut outcome = planned_outcome(&p);
    stamp(&p, &evidence(), &mut outcome).unwrap();
    assert_eq!(outcome.coverage, DenseCoverage::CandidateSet as i32);
    assert_eq!(
        outcome.techniques[0].technique,
        DenseTechnique::BitplaneStaged as i32
    );
    assert_eq!(outcome.preset, "bitplane-balanced-v1");
    let p = plan(Mode::Balanced, Request::Fp32, &caps).unwrap();
    assert_eq!(
        (p.route, p.pool_selection),
        (Route::Fp32Pool, DenseTechnique::BitplaneStaged)
    );
}

fn measured(technique: DenseTechnique, output: Precision) -> crate::pb::DensePolicyPoint {
    crate::pb::DensePolicyPoint {
        k: 10,
        candidates: 40,
        filter_selectivity_ppm_min: 1,
        filter_selectivity_ppm_max: 1_000_000,
        measured_recall_ppm: 990_000,
        mode: Mode::Balanced as i32,
        technique: technique as i32,
        selection_precision: Precision::Quantized as i32,
        output_precision: output as i32,
        filter_strategy: Strategy::Speed as i32,
        shape: crate::pb::DenseExecutionShape::Unary as i32,
        approximate_p50_us: 10,
        approximate_p99_us: 20,
        exhaustive_p50_us: 100,
        exhaustive_p99_us: 200,
        ..Default::default()
    }
}

#[test]
fn qualified_points_bind_their_technique_and_refuse_unserved_regimes() {
    let caps = ProviderCaps {
        staged: true,
        ..turbovec()
    };
    let auto = request(Mode::Auto, Request::Auto);
    let point = measured(DenseTechnique::BitplaneStaged, Precision::Quantized);
    let p = super::qualified(auto, &caps, &point).unwrap();
    assert_eq!((p.route, p.resolved_mode), (Route::Staged, Mode::Balanced));
    assert!(p.policy_qualified);
    assert_eq!(p.filter_strategy, Strategy::Speed);
    assert!(planned_outcome(&p).policy_qualified);
    let fp32 = measured(DenseTechnique::BitplaneStaged, Precision::Fp32);
    let p = super::qualified(request(Mode::Auto, Request::Fp32), &caps, &fp32).unwrap();
    assert_eq!(p.route, Route::Fp32Pool);
    let walk = measured(DenseTechnique::HnswWalk, Precision::Quantized);
    assert!(super::qualified(auto, &caps, &walk).is_err());
    let unstaged = turbovec();
    assert!(super::qualified(auto, &unstaged, &point).is_err());
    let mut graph = measured(DenseTechnique::HnswWalk, Precision::Fp32);
    graph.selection_precision = Precision::Fp32 as i32;
    graph.patience_saturation_ppm = Some(990_000);
    graph.patience_hops = Some(15);
    let p = super::qualified(auto, &hnsw(), &graph).unwrap();
    assert_eq!((p.route, p.preset), (Route::Walk, None));
    let mut no_patience = hnsw();
    no_patience.patience = false;
    assert!(super::qualified(auto, &no_patience, &graph).is_err());
}

#[test]
fn receipts_never_invent_parts() {
    let p = plan(Mode::Exhaustive, Request::Auto, &turbovec()).unwrap();
    let mut outcome = planned_outcome(&p);
    let empty = Evidence {
        shards: Some(shards(0, 0, 0)),
        returned: 0,
        ..evidence()
    };
    stamp(&p, &empty, &mut outcome).unwrap();
    assert_eq!(outcome.coverage, DenseCoverage::ExhaustiveCertified as i32);
    assert!(outcome.techniques.is_empty(), "no consulted part, no count");
    let p = plan(Mode::Balanced, Request::Auto, &hnsw()).unwrap();
    let mut outcome = planned_outcome(&p);
    stamp(&p, &Evidence::default(), &mut outcome).unwrap();
    assert!(outcome.techniques.is_empty());
    assert_eq!(outcome.coverage, DenseCoverage::CandidateSet as i32);
}
