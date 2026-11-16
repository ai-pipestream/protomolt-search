use prost::Message;

use super::*;
use crate::pb::{
    DenseExecutionMode as Mode, DenseExecutionShape as Shape, DenseFilterStrategy as Strategy,
    DenseScorePrecision as Precision, DenseTechnique as Technique,
};

fn point(k: u32, candidates: u32, recall: u32) -> DensePolicyPoint {
    DensePolicyPoint {
        k,
        filter_selectivity_ppm_min: 500_000,
        filter_selectivity_ppm_max: UNFILTERED_PPM,
        candidates,
        measured_recall_ppm: recall,
        mode: Mode::Balanced as i32,
        technique: Technique::HnswWalk as i32,
        selection_precision: Precision::Fp32 as i32,
        output_precision: Precision::Fp32 as i32,
        filter_strategy: Strategy::EnumerateSmall as i32,
        shape: Shape::Unary as i32,
        approximate_p50_us: 10,
        approximate_p99_us: 20,
        exhaustive_p50_us: 100,
        exhaustive_p99_us: 200,
        ..Default::default()
    }
}

fn document(points: Vec<DensePolicyPoint>) -> DenseExecutionPolicyDocument {
    DenseExecutionPolicyDocument {
        format_version: FORMAT_VERSION,
        policy_id: "graph-v2".into(),
        embedding_model: "test".into(),
        provider_backend: "hnsw".into(),
        scoring_fingerprint: "fp".into(),
        corpus_version: VERSION.into(),
        corpus_generation: 3,
        corpus_rows: 1000,
        dimensions: 16,
        measured_queries: 32,
        target_recall_ppm: 950_000,
        points,
        hardware_fingerprint: host_fingerprint(&local_host_profile()),
        host: Some(local_host_profile()),
    }
}

const VERSION: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn key(k: u32, depth: u32, selectivity: u32) -> RequestKey {
    RequestKey {
        k,
        candidate_depth: depth,
        filter_selectivity_ppm: selectivity,
        output_precision: Precision::Fp32,
        shape: Shape::Unary,
    }
}

#[test]
fn round_trips_through_bytes_and_fingerprints_them() {
    let doc = document(vec![point(10, 40, 990_000)]);
    let bytes = doc.encode_to_vec();
    let policy = DenseExecutionPolicy::decode(&bytes).unwrap();
    assert_eq!(policy.fingerprint(), crate::sha256::hex_digest(&bytes));
    let dir = std::env::temp_dir().join(format!("dense-policy-v2-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    policy.save(&path).unwrap();
    let loaded = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(loaded.document(), &doc);
    assert_eq!(loaded.fingerprint(), policy.fingerprint());
    std::fs::remove_dir_all(dir).unwrap();
}

/// One way to break a valid document.
type Mutation = Box<dyn Fn(&mut DenseExecutionPolicyDocument)>;

#[test]
fn malformed_documents_refuse_by_name() {
    let v1 = b"format_version = 1\npolicy_id = \"old\"\n";
    assert!(DenseExecutionPolicy::decode(v1).is_err());
    let cases: Vec<(Mutation, &str)> = vec![
        (Box::new(|d| d.format_version = 1), "format_version"),
        (Box::new(|d| d.policy_id.clear()), "policy_id"),
        (Box::new(|d| d.target_recall_ppm = 0), "target_recall_ppm"),
        (Box::new(|d| d.points.clear()), "at least one point"),
        (
            Box::new(|d| d.points[0].mode = Mode::Exhaustive as i32),
            "mode",
        ),
        (Box::new(|d| d.points[0].technique = 0), "technique"),
        (Box::new(|d| d.points[0].shape = 0), "shape"),
        (
            Box::new(|d| d.points[0].filter_strategy = 0),
            "filter_strategy",
        ),
        (Box::new(|d| d.points[0].candidates = 5), "candidates"),
        (
            Box::new(|d| d.points[0].filter_selectivity_ppm_min = 0),
            "selectivity band",
        ),
        (
            Box::new(|d| d.points[0].patience_hops = Some(3)),
            "patience",
        ),
        (Box::new(|d| d.points.push(d.points[0])), "overlap"),
        (
            Box::new(|d| {
                let mut narrower = d.points[0];
                narrower.filter_selectivity_ppm_max = 600_000;
                d.points.push(narrower)
            }),
            "overlap",
        ),
        (Box::new(|d| d.points[0].candidates = 1001), "corpus_rows"),
        (
            Box::new(|d| d.points[0].measured_recall_ppm = 0),
            "measured_recall_ppm",
        ),
        (
            Box::new(|d| d.points[0].enumerate_max_rows = Some(1001)),
            "enumerate_max_rows",
        ),
        (Box::new(|d| d.policy_id = " graph-v2".into()), "whitespace"),
        (Box::new(|d| d.corpus_version.clear()), "corpus_version"),
    ];
    for (mutate, needle) in cases {
        let mut doc = document(vec![point(10, 40, 990_000)]);
        mutate(&mut doc);
        let error = DenseExecutionPolicy::from_document(doc).unwrap_err();
        assert!(error.contains(needle), "{needle}: {error}");
    }
}

#[test]
fn identity_mismatches_name_the_field() {
    let policy =
        DenseExecutionPolicy::from_document(document(vec![point(10, 40, 990_000)])).unwrap();
    let live = LiveIdentity {
        provider_backend: "hnsw".into(),
        scoring_fingerprint: "fp".into(),
        corpus_version: VERSION.into(),
        corpus_generation: 3,
        corpus_rows: 1000,
        dimensions: 16,
    };
    policy.verify_identity(&live).unwrap();
    for (mutate, field) in [
        (
            Box::new(|l: &mut LiveIdentity| l.corpus_generation = 4) as Box<dyn Fn(&mut _)>,
            "corpus_generation",
        ),
        (
            Box::new(|l: &mut LiveIdentity| l.corpus_rows = 1),
            "corpus_rows",
        ),
        (
            Box::new(|l: &mut LiveIdentity| l.scoring_fingerprint = "x".into()),
            "scoring_fingerprint",
        ),
        (
            Box::new(|l: &mut LiveIdentity| l.corpus_version = "f".repeat(64)),
            "corpus_version",
        ),
    ] {
        let mut changed = live.clone();
        mutate(&mut changed);
        let error = policy.verify_identity(&changed).unwrap_err();
        assert!(error.contains(field), "{error}");
    }
}

#[test]
fn qualification_binds_every_key_field_and_the_recall_target() {
    let mut fast = point(10, 20, 960_000);
    fast.mode = Mode::Fast as i32;
    let policy = DenseExecutionPolicy::from_document(document(vec![
        point(10, 40, 990_000),
        fast,
        point(10, 80, 900_000),
    ]))
    .unwrap();
    let Qualification::Qualified(hit) = policy.qualify(key(10, 0, UNFILTERED_PPM)) else {
        panic!("qualifies")
    };
    assert_eq!(
        (hit.point.candidates, hit.point.mode),
        (20, Mode::Fast as i32)
    );
    let Qualification::Qualified(hit) = policy.qualify(key(10, 40, 600_000)) else {
        panic!("named depth")
    };
    assert_eq!(hit.point.candidates, 40);
    for unqualified in [
        key(10, 80, UNFILTERED_PPM),
        key(10, 30, UNFILTERED_PPM),
        key(10, 0, 100_000),
        key(5, 0, UNFILTERED_PPM),
        key(0, 0, UNFILTERED_PPM),
        RequestKey {
            output_precision: Precision::Quantized,
            ..key(10, 0, UNFILTERED_PPM)
        },
        RequestKey {
            shape: Shape::Streaming,
            ..key(10, 0, UNFILTERED_PPM)
        },
    ] {
        assert!(
            matches!(policy.qualify(unqualified), Qualification::Unqualified(_)),
            "{unqualified:?}"
        );
    }
}

#[test]
fn a_point_that_meets_recall_but_measured_slower_routes_to_exhaustive() {
    let mut slow = point(10, 40, 990_000);
    slow.approximate_p50_us = 150;
    slow.approximate_p99_us = 300;
    let mut faster = point(10, 80, 990_000);
    faster.approximate_p50_us = 60;
    faster.approximate_p99_us = 90;
    let policy = DenseExecutionPolicy::from_document(document(vec![slow])).unwrap();
    let Qualification::Unqualified(reason) = policy.qualify(key(10, 0, UNFILTERED_PPM)) else {
        panic!("slower than exhaustive")
    };
    assert!(reason.contains("faster"), "{reason}");
    let policy =
        DenseExecutionPolicy::from_document(document(vec![point(10, 40, 990_000), faster]))
            .unwrap();
    let Qualification::Qualified(hit) = policy.qualify(key(10, 0, UNFILTERED_PPM)) else {
        panic!("qualifies")
    };
    assert_eq!(
        hit.point.candidates, 40,
        "fastest p50 wins over fewer candidates"
    );
}

#[test]
fn selectivity_is_floored_and_whole_when_unfiltered() {
    assert_eq!(selectivity_ppm(5, 10), 500_000);
    assert_eq!(selectivity_ppm(1, 10_000_000), 1);
    assert_eq!(selectivity_ppm(0, 10), 0);
    assert_eq!(selectivity_ppm(10, 10), UNFILTERED_PPM);
}

#[test]
fn disjoint_bands_and_distinct_depths_coexist() {
    let mut low = point(10, 40, 990_000);
    low.filter_selectivity_ppm_min = 1;
    low.filter_selectivity_ppm_max = 499_999;
    let deeper = point(10, 80, 995_000);
    DenseExecutionPolicy::from_document(document(vec![point(10, 40, 990_000), low, deeper]))
        .unwrap();
}

#[test]
fn corpus_versions_bind_every_shard_epoch_and_incarnation() {
    let a = [7u8; 32];
    let b = [8u8; 32];
    let base = corpus_version([(3, &a[..]), (5, &b[..])]);
    assert!(is_corpus_version(&base));
    for other in [
        corpus_version([(4, &a[..]), (5, &b[..])]),
        corpus_version([(3, &b[..]), (5, &b[..])]),
        corpus_version([(5, &b[..]), (3, &a[..])]),
        corpus_version([(3, &a[..])]),
    ] {
        assert_ne!(other, base);
    }
}
