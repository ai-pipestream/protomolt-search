//! Small shared pieces: ladder argument checks, the FP32 query leaf,
//! exact medians, response checks, and the human-readable reports.

use crate::pb::{
    search_query, selection_query, DenseExecutionMode, DensePrecisionRequest, DenseQuery,
    DenseScorePrecision, QueryResponse, SearchQuery, SelectionQuery,
};

use super::super::UnmetTarget;
use super::MeasuredProfile;

pub(super) fn sorted_positive(name: &str, values: &[u32]) -> Result<Vec<u32>, String> {
    if values.is_empty() {
        return Err(format!("{name} must name at least one value"));
    }
    if values.contains(&0) {
        return Err(format!("{name} must be positive"));
    }
    let mut values = values.to_vec();
    values.sort_unstable();
    values.dedup();
    Ok(values)
}

/// One held-out query: its vector, the field it reads, the model it came
/// from and its position.
#[derive(Clone, Copy)]
pub(super) struct Probe<'a> {
    pub(super) vector: &'a [f32],
    pub(super) field: &'a str,
    /// The model the held-out vectors came from; every shard checks it.
    pub(super) embedding_model: &'a str,
    pub(super) index: usize,
}

pub(super) fn fp32_leaf(probe: Probe<'_>) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "dense".into(),
            query: Some(search_query::Query::Dense(DenseQuery {
                field: probe.field.to_string(),
                embedding_model: probe.embedding_model.to_string(),
                vector: probe.vector.to_vec(),
                // The profile describes an exhaustive quantized selection
                // whose pool is rescored in FP32; check_exact refuses any
                // other technique rather than measuring a different thing.
                execution_mode: DenseExecutionMode::Balanced as i32,
                precision: DensePrecisionRequest::Fp32 as i32,
                ..Default::default()
            })),
        })),
    }
}

/// The lower median by rank: sorted samples, index `(n - 1) / 2`. Exact,
/// no interpolation between samples.
pub(super) fn p50(samples: &mut [f64]) -> f64 {
    samples.sort_by(f64::total_cmp);
    samples[(samples.len() - 1) / 2]
}

pub(super) fn check_exact(response: &QueryResponse, k: u32, index: usize) -> Result<(), String> {
    if response.hits.len() != k as usize {
        return Err(format!(
            "query {index} returned {} hits for k={k}",
            response.hits.len()
        ));
    }
    match &response.dense_execution {
        Some(outcome)
            if outcome.selection_precision == DenseScorePrecision::Quantized as i32
                && !outcome.techniques.is_empty()
                && outcome
                    .techniques
                    .iter()
                    .all(|t| t.technique == crate::pb::DenseTechnique::QuantizedScan as i32) =>
        {
            Ok(())
        }
        Some(outcome) => Err(format!(
            "query {index} did not run an exhaustive selection: {}",
            outcome.planner_reason
        )),
        None => Err(format!(
            "query {index} carries no dense_execution provenance"
        )),
    }
}

pub fn describe_unmet(unmet: &[UnmetTarget]) -> String {
    unmet
        .iter()
        .map(|u| {
            format!(
                "k={} target={} (best worst-query recall {} at {} candidates)",
                u.k, u.target_recall_ppm, u.best_min_recall_ppm, u.best_candidates
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The ladder as a fixed-width table: one line per rung with expansion
/// over `k`, mean and worst-query recall, and the p50 phases.
pub fn ladder_table(measured: &MeasuredProfile) -> String {
    let mut out = String::from(
        "k        candidates  expansion  mean_recall  min_recall  p50_total_ms  p50_selection_ms  p50_rerank_ms  p50_client_ms\n",
    );
    for row in &measured.ladder {
        let m = &row.measurement;
        out.push_str(&format!(
            "{:<8} {:>10}  {:>8.4}x  {:>11.6}  {:>10.6}  {:>12.3}  {:>16.3}  {:>13.3}  {:>13.3}\n",
            m.k,
            m.candidates,
            f64::from(m.candidates) / f64::from(m.k),
            f64::from(m.mean_recall_ppm) / 1e6,
            f64::from(m.min_recall_ppm) / 1e6,
            m.p50_total_ms,
            m.p50_selection_ms,
            m.p50_rerank_ms,
            row.p50_client_ms,
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::check_exact;
    use crate::pb::{
        DenseExecutionOutcome, DenseScorePrecision, DenseTechnique, DenseTechniqueCount, QueryHit,
        QueryResponse,
    };

    #[test]
    fn check_exact_rejects_empty_or_non_quantized_techniques() {
        let make = |techniques: Vec<DenseTechniqueCount>| QueryResponse {
            hits: vec![QueryHit::default(); 2],
            dense_execution: Some(DenseExecutionOutcome {
                selection_precision: DenseScorePrecision::Quantized as i32,
                planner_reason: "remote quantized scan".into(),
                techniques,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(check_exact(&make(Vec::new()), 2, 0).is_err());
        assert!(check_exact(
            &make(vec![DenseTechniqueCount {
                technique: DenseTechnique::HnswWalk as i32,
                parts: 1,
            }]),
            2,
            0
        )
        .is_err());
        assert!(check_exact(
            &make(vec![DenseTechniqueCount {
                technique: DenseTechnique::QuantizedScan as i32,
                parts: 2,
            }]),
            2,
            0
        )
        .is_ok());
    }
}
