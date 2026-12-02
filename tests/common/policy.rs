//! Checks shared by the suites that install a measured dense policy.

use pipestream_search::dense_policy::{DenseExecutionPolicy, Qualification, RequestKey};
use pipestream_search::pb::{
    DenseExecutionMode as Mode, DenseExecutionOutcome, DenseExecutionPolicyDocument, DenseTechnique,
};

/// `outcome` is what `policy` says `AUTO` does for `key`: its fastest
/// qualifying point, or the exhaustive technique with the policy's own
/// reason. Which of the two a measured policy says rests on the latencies a
/// sweep timed, so a test asserts the agreement and never the branch.
pub fn assert_auto_follows(
    policy: &DenseExecutionPolicy,
    key: RequestKey,
    outcome: &DenseExecutionOutcome,
) {
    match policy.qualify(key) {
        Qualification::Qualified(hit) => {
            assert!(outcome.policy_qualified, "{outcome:?}");
            assert_eq!(outcome.policy_id, policy.policy_id());
            assert_eq!(outcome.policy_fingerprint, policy.fingerprint());
            assert_eq!(outcome.policy_point, Some(hit.point));
            assert_eq!(outcome.resolved_mode, hit.point.mode);
            assert_eq!(outcome.candidate_depth, hit.point.candidates);
        }
        Qualification::Unqualified(reason) => {
            assert!(!outcome.policy_qualified, "{outcome:?}");
            assert_eq!(outcome.resolved_mode, Mode::Exhaustive as i32);
            assert!(reason.contains(policy.policy_id()), "{reason}");
            assert_eq!(outcome.fallback_reason, reason);
        }
    }
}

/// The measured document with every point's latencies replaced by a fixed
/// pair in which only the staged technique beats the exhaustive scan. Which
/// of two scans a host times as quicker is not something a test may rest on.
pub fn with_staged_faster(mut doc: DenseExecutionPolicyDocument) -> DenseExecutionPolicy {
    for point in &mut doc.points {
        let staged = point.technique == DenseTechnique::BitplaneStaged as i32;
        let (approximate, exhaustive) = if staged { (1, 2) } else { (2, 1) };
        point.approximate_p50_us = approximate;
        point.approximate_p99_us = approximate;
        point.exhaustive_p50_us = exhaustive;
        point.exhaustive_p99_us = exhaustive;
    }
    DenseExecutionPolicy::from_document(doc).unwrap()
}
