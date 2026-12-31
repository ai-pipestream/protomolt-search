//! A relay below a clustered vector provider, whose rows are of every shard.

use super::behind_relays::limited;
use super::clustered_loss::clustered_backend;
use super::*;
use common::in_process_node::serve_in_process;
use pipestream_search::harness::{embedding, sealed_backend_rows, TEST_MODEL};
use pipestream_search::relay::RelayService;
use tonic::Code;

/// The provider's rows of a child stay in the answer whatever the relay lacks, so the
/// relay is lost as a whole: no answer has rows of a shard that it names as missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_below_a_clustered_provider_answers_for_every_child_or_for_none() {
    let fleet = FaultyFleet::start().await;
    let below = limited(fleet.coordinator_of(&[&fleet.shard_0, &fleet.primary]));
    let relay = RelayService::new(std::sync::Arc::new(below));
    let (link, _) = serve_in_process(relay.into_server(pipestream_search::MAX_MESSAGE_BYTES));
    let built_from = sealed_backend_rows(vec![fleet.node(0), fleet.node(1)]).await;
    let name = "in-process://relay".to_string();
    let over = limited(fleet.coordinator_of(&[&name]))
        .with_link(&name, link)
        .with_clustered_turbovec(
            clustered_backend().await,
            "vector",
            embedding(TEST_MODEL, DIM),
            built_from,
        );
    for (mode, rpc) in [
        (FusionMode::GlobalRank, "ShardLegs"),
        (FusionMode::ScoreBlend, "ShardLegs"),
        (FusionMode::Cascade, "Bm25Rescore"),
    ] {
        let request = HybridSearchRequest {
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            text: "zebra".into(),
            vector: fleet.qvec.clone(),
            k: 8,
            legs: Some(HybridLegOptions {
                fusion_mode: mode as i32,
                leg_k: 8,
                ..Default::default()
            }),
            ..Default::default()
        };
        let whole = over.hybrid_search(Request::new(request.clone())).await;
        assert_eq!(whole.unwrap().into_inner().coverage, coverage(2, 2, 0));
        fleet.faults.refuse(rpc, Code::Unavailable);
        let partial = over.hybrid_search(Request::new(request)).await;
        fleet.faults.heal();
        let error = partial.expect_err("its only relay is lost");
        assert_eq!(error.code(), Code::Unavailable, "{mode:?}: {error}");
    }
}
