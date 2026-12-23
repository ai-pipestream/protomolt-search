//! The relay's merge of its children's vector backends.

use super::merge_vector_backend;
use crate::pb::{GetVectorBackendResponse, VectorBackendDescriptor, VectorQualityContract};

fn child_report(rows: u64, caps: &[&str]) -> GetVectorBackendResponse {
    GetVectorBackendResponse {
        descriptor: Some(VectorBackendDescriptor {
            backend_kind: "embedded-turbovec".into(),
            backend_version: "1".into(),
            dim: 32,
            bits_per_dimension: 4,
            metric: "dot".into(),
            score_direction: 1,
            scoring_fingerprint: "fp-v1".into(),
            quality_contract: VectorQualityContract::ExhaustiveNativeScore as i32,
            capabilities: caps.iter().map(|s| (*s).to_string()).collect(),
        }),
        num_vectors: rows,
        stats_incarnation: vec![1; 32],
        leaf_shards: 1,
        ..Default::default()
    }
}

#[test]
fn merge_vector_backend_intersects_dynamic_capabilities_in_either_child_order() {
    let children = vec!["c0".to_string(), "c1".to_string()];
    let staged = child_report(
        40_000,
        &["batch_query", "exhaustive_completion", "staged_top_k"],
    );
    let small = child_report(2_048, &["batch_query", "exhaustive_completion"]);

    for pair in [[staged.clone(), small.clone()], [small, staged.clone()]] {
        let merged = merge_vector_backend(&children, &pair).unwrap();
        assert_eq!(merged.num_vectors, 42_048);
        assert_eq!(
            merged.descriptor.unwrap().capabilities,
            vec![
                "batch_query".to_string(),
                "exhaustive_completion".to_string()
            ]
        );
    }

    let missing_completion = child_report(2_048, &["batch_query"]);
    assert!(merge_vector_backend(&children, &[staged.clone(), missing_completion]).is_err());

    let mut missing_incarnation = staged.clone();
    missing_incarnation.stats_incarnation.clear();
    let err = merge_vector_backend(&children, &[staged, missing_incarnation]).unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(err.message().contains("stats_incarnation"), "{err}");
}

#[test]
fn a_relay_answers_for_its_childrens_leaf_shards_and_refuses_a_child_with_none() {
    let children = vec!["c0".to_string(), "c1".to_string()];
    let node = child_report(10, &["batch_query"]);
    let relay = GetVectorBackendResponse {
        leaf_shards: 3,
        ..node.clone()
    };
    let merged = merge_vector_backend(&children, &[node.clone(), relay]).unwrap();
    assert_eq!(merged.leaf_shards, 4);
    let silent = GetVectorBackendResponse {
        leaf_shards: 0,
        ..node.clone()
    };
    let err = merge_vector_backend(&children, &[node, silent]).unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert_eq!(err.message(), "relay: child 1 (c1) reports no leaf shards");
}

#[test]
fn a_relay_refuses_children_whose_leaf_shards_overflow_the_sum() {
    let children = vec!["c0".to_string(), "c1".to_string()];
    let node = child_report(10, &["batch_query"]);
    let most = GetVectorBackendResponse {
        leaf_shards: u32::MAX,
        ..node.clone()
    };
    let err = merge_vector_backend(&children, &[most, node]).unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        err.message(),
        "relay: child 1 (c1) overflows the summed leaf shard count"
    );
}

#[test]
fn a_relay_presents_one_embedding_and_refuses_children_that_state_different_ones() {
    let children = vec!["c0".to_string(), "c1".to_string()];
    let stated = |model: &str| GetVectorBackendResponse {
        vector_embedding: Some(crate::pb::VectorEmbedding::dot_product(model, 32)),
        ..child_report(10, &["batch_query"])
    };
    let merged = merge_vector_backend(&children, &[stated("a"), stated("a")]).unwrap();
    assert_eq!(
        merged.vector_embedding,
        Some(crate::pb::VectorEmbedding::dot_product("a", 32))
    );
    // An empty child that states nothing (a reshard child before its bind)
    // does not count, in either position.
    let empty = child_report(0, &["batch_query"]);
    for pair in [[stated("a"), empty.clone()], [empty.clone(), stated("a")]] {
        let merged = merge_vector_backend(&children, &pair).unwrap();
        assert_eq!(merged.vector_embedding.unwrap().model, "a");
    }
    for pair in [
        [stated("a"), stated("b")],
        [stated("a"), child_report(10, &["batch_query"])],
    ] {
        let err = merge_vector_backend(&children, &pair).unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(
            err.message().contains("child 1 (c1)") && err.message().contains("\"a\""),
            "{err}"
        );
    }
}
