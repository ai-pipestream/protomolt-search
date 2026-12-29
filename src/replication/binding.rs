//! A logged mapped binding applied to a receiver of the source's log.

use tonic::transport::Channel;

use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::wal::LoggedBinding;
use crate::pb::{ApplyWalBindingRequest, ApplyWalBindingResponse};

/// Bind `receiver` (a replica, or a child of a live reshard) to the
/// source's mapping and hold its acknowledgment to the logged record. A
/// receiver already bound to exactly this mapping acknowledges it again,
/// so a retry is safe.
pub(super) async fn apply_logged_binding(
    client: &mut NodeServiceClient<Channel>,
    binding: &LoggedBinding,
    (receiver, turn): (&str, Option<u64>),
) -> Result<(), String> {
    let request = ApplyWalBindingRequest {
        collection: String::new(),
        plan_fingerprint: binding.plan_fingerprint.clone(),
        body_path: binding.body_path.clone(),
        materialize_sha: binding.materialize_sha.clone(),
        analysis_sha: binding.analysis_sha.clone(),
        analysis_contract: binding.analysis_contract.clone(),
        vector_binding: binding.vector_binding.clone(),
        index_contract: binding.index_contract.clone(),
    };
    let response = client
        .apply_wal_binding(super::to_replica(request, turn))
        .await
        .map_err(|error| format!("apply mapped binding to the {receiver}: {error}"))?
        .into_inner();
    require_acknowledged(binding, &response, receiver)
}

/// A receiver that predates a part of the binding accepts the request and
/// leaves that part out of its reply: it did not store it.
fn require_acknowledged(
    binding: &LoggedBinding,
    response: &ApplyWalBindingResponse,
    receiver: &str,
) -> Result<(), String> {
    let missing = if response.analysis_sha != binding.analysis_sha {
        "mapped analysis contract"
    } else if response.vector_binding != binding.vector_binding {
        "mapped vector binding"
    } else if response.index_contract != binding.index_contract {
        "explicit index contract"
    } else {
        return Ok(());
    };
    Err(format!(
        "the {receiver} did not acknowledge the {missing}; upgrade the receiver"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding() -> LoggedBinding {
        LoggedBinding {
            plan_fingerprint: "plan".into(),
            body_path: "title".into(),
            materialize_sha: "materialize".into(),
            analysis_sha: "analysis".into(),
            analysis_contract: vec![1],
            vector_binding: vec![2],
            index_contract: vec![3],
        }
    }

    fn echo(binding: &LoggedBinding) -> ApplyWalBindingResponse {
        ApplyWalBindingResponse {
            already_bound: false,
            analysis_sha: binding.analysis_sha.clone(),
            vector_binding: binding.vector_binding.clone(),
            index_contract: binding.index_contract.clone(),
        }
    }

    #[test]
    fn a_full_echo_is_an_acknowledgment_bound_before_or_not() {
        let binding = binding();
        for already_bound in [false, true] {
            let response = ApplyWalBindingResponse {
                already_bound,
                ..echo(&binding)
            };
            assert_eq!(require_acknowledged(&binding, &response, "replica"), Ok(()));
        }
    }

    #[test]
    fn each_part_missing_from_the_echo_refuses_by_name() {
        let binding = binding();
        let mut no_analysis = echo(&binding);
        no_analysis.analysis_sha.clear();
        let mut no_vector = echo(&binding);
        no_vector.vector_binding.clear();
        let mut no_index = echo(&binding);
        no_index.index_contract.clear();
        for (response, missing) in [
            (no_analysis, "mapped analysis contract"),
            (no_vector, "mapped vector binding"),
            (no_index, "explicit index contract"),
        ] {
            let error = require_acknowledged(&binding, &response, "live child http://c:1")
                .expect_err("a part of the binding was not echoed");
            assert_eq!(
                error,
                format!(
                    "the live child http://c:1 did not acknowledge the {missing}; upgrade the \
                     receiver"
                )
            );
        }
    }
}
