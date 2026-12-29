//! Exact-key qualification of a request against the measured points.

use crate::pb::{DenseExecutionShape, DensePolicyPoint, DenseScorePrecision};

use super::{DenseExecutionPolicy, UNFILTERED_PPM};

/// The request side of the key. `candidate_depth` is the request's
/// `selection_k`; 0 means the request named none, and the cheapest
/// qualifying depth is chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestKey {
    pub k: u32,
    pub candidate_depth: u32,
    pub filter_selectivity_ppm: u32,
    pub output_precision: DenseScorePrecision,
    pub shape: DenseExecutionShape,
}

/// The policy and the point that admitted approximation.
#[derive(Debug, Clone, PartialEq)]
pub struct Qualified {
    pub policy_id: String,
    pub policy_fingerprint: String,
    pub embedding_model: String,
    pub measured_queries: u32,
    pub target_recall_ppm: u32,
    pub point: DensePolicyPoint,
}

/// A qualifying point, or why no point qualifies (the request then runs the
/// exhaustive technique and the reason is disclosed).
#[derive(Debug, Clone, PartialEq)]
pub enum Qualification {
    Qualified(Box<Qualified>),
    Unqualified(String),
}

/// How near a policy's points come to a request, nearest last.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Measured {
    /// No point has the key's shape.
    Nothing,
    /// A point has the shape, for another request.
    Shape,
    /// A point describes the request, whether it qualifies or not.
    Request,
}

impl DenseExecutionPolicy {
    /// How near the points come to `key`: of two shapes a request could run
    /// in, the one measured nearer is the one whose verdict explains it.
    pub fn measured(&self, key: &RequestKey) -> Measured {
        let nearness = |point: &DensePolicyPoint| {
            if matches(point, key) {
                Measured::Request
            } else if point.shape == key.shape as i32 {
                Measured::Shape
            } else {
                Measured::Nothing
            }
        };
        let points = self.points().iter().map(nearness);
        points.max().unwrap_or(Measured::Nothing)
    }

    /// The fastest point the key matches exactly whose measured recall meets
    /// the target and whose approximate p50 is at most the document's
    /// `max_speed_ratio_ppm` of the exhaustive one: lowest p50, then fewest
    /// candidates, then FAST.
    pub fn qualify(&self, key: RequestKey) -> Qualification {
        let id = self.policy_id();
        if key.k == 0 {
            return Qualification::Unqualified(format!(
                "policy {id:?} qualifies only an explicit k"
            ));
        }
        if !(1..=UNFILTERED_PPM).contains(&key.filter_selectivity_ppm) {
            return Qualification::Unqualified(format!(
                "live filter selectivity {} ppm admits no measured band",
                key.filter_selectivity_ppm
            ));
        }
        let target = self.target_recall_ppm();
        let ratio = self.document().max_speed_ratio_ppm;
        let mut matching: Vec<&DensePolicyPoint> = self
            .points()
            .iter()
            .filter(|p| matches(p, &key) && p.measured_recall_ppm >= target)
            .filter(|p| fast_enough(p, ratio))
            .collect();
        matching.sort_by_key(|p| {
            (
                p.approximate_p50_us,
                p.candidates,
                std::cmp::Reverse(p.mode),
            )
        });
        match matching.first() {
            Some(point) => Qualification::Qualified(Box::new(Qualified {
                policy_id: id.to_string(),
                policy_fingerprint: self.fingerprint().to_string(),
                embedding_model: self.document().embedding_model.clone(),
                measured_queries: self.measured_queries(),
                target_recall_ppm: target,
                point: **point,
            })),
            None => Qualification::Unqualified(format!(
                "policy {id:?} measured no point both meeting {target} ppm recall and at \
                 most {ratio} ppm of the exhaustive technique's p50 for k={} depth {} at \
                 selectivity {} ppm, {} precision, {} shape",
                key.k,
                key.candidate_depth,
                key.filter_selectivity_ppm,
                key.output_precision.as_str_name(),
                key.shape.as_str_name()
            )),
        }
    }
}

/// Whether the approximate p50 is at most `ratio_ppm` of the exhaustive p50.
fn fast_enough(point: &DensePolicyPoint, ratio_ppm: u32) -> bool {
    u64::from(point.approximate_p50_us) * 1_000_000
        <= u64::from(point.exhaustive_p50_us) * u64::from(ratio_ppm)
}

fn matches(point: &DensePolicyPoint, key: &RequestKey) -> bool {
    point.k == key.k
        && (point.filter_selectivity_ppm_min..=point.filter_selectivity_ppm_max)
            .contains(&key.filter_selectivity_ppm)
        && point.output_precision == key.output_precision as i32
        && point.shape == key.shape as i32
        && (key.candidate_depth == 0 || point.candidates == key.candidate_depth)
}
