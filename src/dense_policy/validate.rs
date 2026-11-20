//! Strict validation of a version-2 policy document.

use crate::pb::{
    DenseExecutionMode as Mode, DenseExecutionPolicyDocument, DenseExecutionShape as Shape,
    DenseFilterStrategy as Strategy, DensePolicyPoint, DenseScorePrecision as Precision,
    DenseTechnique as Technique,
};

use super::{FORMAT_VERSION, MAX_FINISH_SETTLE_US, UNFILTERED_PPM};

/// Refuse anything but a complete, unambiguous version-2 document.
pub(super) fn document(doc: &DenseExecutionPolicyDocument) -> Result<(), String> {
    if doc.format_version != FORMAT_VERSION {
        return Err(format!(
            "format_version {} is not {FORMAT_VERSION}; the version-1 TOML schema is not read",
            doc.format_version
        ));
    }
    for (name, value) in [
        ("policy_id", &doc.policy_id),
        ("embedding_model", &doc.embedding_model),
        ("provider_backend", &doc.provider_backend),
        ("scoring_fingerprint", &doc.scoring_fingerprint),
    ] {
        if value.is_empty() {
            return Err(format!("{name} is empty"));
        }
    }
    if doc.dimensions == 0 || doc.corpus_rows == 0 || doc.measured_queries == 0 {
        return Err("dimensions, corpus_rows and measured_queries must be positive".into());
    }
    if !(1..=UNFILTERED_PPM).contains(&doc.target_recall_ppm) {
        return Err(format!(
            "target_recall_ppm {} is outside 1..=1000000",
            doc.target_recall_ppm
        ));
    }
    if doc.points.is_empty() {
        return Err("a policy measures at least one point".into());
    }
    for (index, point) in doc.points.iter().enumerate() {
        self::point(point, doc.corpus_rows).map_err(|why| format!("point {index}: {why}"))?;
    }
    duplicates(&doc.points)
}

fn enums(point: &DensePolicyPoint) -> Result<(), String> {
    match Mode::try_from(point.mode) {
        Ok(Mode::Balanced | Mode::Fast) => {}
        _ => return Err(format!("mode {} is not BALANCED or FAST", point.mode)),
    }
    match Technique::try_from(point.technique) {
        Ok(Technique::HnswWalk) => {}
        _ => {
            return Err(format!(
                "technique {} is not an approximate technique",
                point.technique
            ))
        }
    }
    for (name, value) in [
        ("selection_precision", point.selection_precision),
        ("output_precision", point.output_precision),
    ] {
        match Precision::try_from(value) {
            Ok(Precision::Fp32 | Precision::Quantized) => {}
            _ => return Err(format!("{name} {value} is not FP32 or QUANTIZED")),
        }
    }
    match Strategy::try_from(point.filter_strategy) {
        Ok(Strategy::Speed | Strategy::EnumerateSmall) => {}
        _ => {
            return Err(format!(
                "filter_strategy {} must name the routing that was measured",
                point.filter_strategy
            ))
        }
    }
    match Shape::try_from(point.shape) {
        Ok(Shape::Unary | Shape::Streaming) => Ok(()),
        _ => Err(format!("shape {} is not UNARY or STREAMING", point.shape)),
    }
}

fn point(point: &DensePolicyPoint, corpus_rows: u64) -> Result<(), String> {
    enums(point)?;
    if point.k == 0 || point.candidates < point.k {
        return Err(format!(
            "k {} must be positive and at most candidates {}",
            point.k, point.candidates
        ));
    }
    let band = point.filter_selectivity_ppm_min..=point.filter_selectivity_ppm_max;
    if band.is_empty() || *band.start() == 0 || *band.end() > UNFILTERED_PPM {
        return Err(format!(
            "selectivity band {}..={} ppm is not inside 1..=1000000",
            band.start(),
            band.end()
        ));
    }
    if point.measured_recall_ppm > UNFILTERED_PPM {
        return Err(format!(
            "measured_recall_ppm {} exceeds 1000000",
            point.measured_recall_ppm
        ));
    }
    controls(point, corpus_rows)
}

fn controls(point: &DensePolicyPoint, corpus_rows: u64) -> Result<(), String> {
    match (point.patience_saturation_ppm, point.patience_hops) {
        (Some(ppm), Some(hops)) if (1..=UNFILTERED_PPM).contains(&ppm) && hops >= 1 => {}
        (None, None) => {}
        _ => return Err("patience_saturation_ppm and patience_hops are set together".into()),
    }
    if point
        .finish_settle_us
        .is_some_and(|us| !(1..=MAX_FINISH_SETTLE_US).contains(&us))
    {
        return Err(format!(
            "finish_settle_us is outside 1..={MAX_FINISH_SETTLE_US}"
        ));
    }
    match (point.floor_greediness_ppm, point.floor_clamp_min) {
        (Some(ppm), Some(clamp)) if ppm <= UNFILTERED_PPM && u64::from(clamp) <= corpus_rows => {
            Ok(())
        }
        (None, None) => Ok(()),
        _ => Err("floor_greediness_ppm and floor_clamp_min are set together and in range".into()),
    }
}

/// Two points with one exact key would make the evidence ambiguous.
fn duplicates(points: &[DensePolicyPoint]) -> Result<(), String> {
    let key = |p: &DensePolicyPoint| {
        (
            p.k,
            p.candidates,
            p.filter_selectivity_ppm_min,
            p.filter_selectivity_ppm_max,
            p.mode,
            p.output_precision,
            p.shape,
        )
    };
    let mut keys: Vec<_> = points.iter().map(key).collect();
    keys.sort_unstable();
    match keys.windows(2).find(|pair| pair[0] == pair[1]) {
        Some(pair) => Err(format!("duplicate point key {:?}", pair[0])),
        None => Ok(()),
    }
}
