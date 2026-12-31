//! Routed writes while a node that is not the shard answers at a shard's
//! address: none of the documents of such a write is stored in it.

use super::*;

use common::faulty_node::{serve_faulty, Faults};
use common::older_node::serve_older;
use pipestream_search::coordinator::{stable_routing_hash, TopologyRoute};
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::shard_write_outcome::Outcome;
use pipestream_search::pb::{GetVectorBackendRequest, RoutedIngestMappedResponse};
use pipestream_search::write_outcome::routed_write_failure;
use tonic::{Code, Status};

const SPLIT: u64 = u64::MAX / 2;
const FIRST_IDS: [u64; 2] = [0, 1_000];
/// The topology generation of [`fleet`].
const GENERATION: u64 = 10;

/// A node with a vector backend and no rows, whose ids start at
/// `slot_offset`.
async fn node(analysis: &str, slot_offset: u64, collection: &str) -> String {
    let (addr, _server) = start_empty_node(config(analysis, slot_offset, collection)).await;
    seed_calibration(&addr).await;
    addr
}

fn config(analysis: &str, slot_offset: u64, collection: &str) -> NodeConfig {
    NodeConfig {
        slot_offset,
        collection: collection.to_string(),
        ..case_node_config(analysis.to_string())
    }
}

/// A coordinator of the two shards at `addrs`, with the first ids its map
/// states.
fn fleet(addrs: [&String; 2], first_ids: [Option<u64>; 2]) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(addrs.map(String::clone).to_vec())
        .with_topology_generation(GENERATION)
        .with_slot_offsets(first_ids.to_vec())
        .unwrap()
        .with_hot_topology(vec![Some((0, SPLIT)), Some((SPLIT + 1, u64::MAX))])
        .unwrap()
}

/// [`fleet`]'s routes at other addresses and first ids.
fn routes(addrs: [&String; 2], first_ids: [u64; 2]) -> Vec<TopologyRoute> {
    let ranges = [(0, SPLIT), (SPLIT + 1, u64::MAX)];
    let route = |shard: usize| TopologyRoute {
        addr: addrs[shard].clone(),
        replica: None,
        hash_range: Some(ranges[shard]),
        placement: None,
        slot_offset: Some(first_ids[shard]),
    };
    vec![route(0), route(1)]
}

/// Six documents, three for each shard.
fn documents() -> Vec<RoutedMappedDocument> {
    let keys = (0u64..).map(|i| format!("law.v1.Case/case-{i}").into_bytes());
    let mut taken = [0, 0];
    let fair = keys.filter(|key| {
        let shard = usize::from(stable_routing_hash(key) > SPLIT);
        taken[shard] += 1;
        taken[shard] <= 3
    });
    let document = |(i, stable_key)| RoutedMappedDocument {
        stable_key,
        document: doc(i).encode(),
    };
    fair.take(6).enumerate().map(document).collect()
}

/// Write [`documents`] through `coordinator` at topology `generation`.
async fn write(
    coordinator: &CoordinatorServiceImpl,
    generation: u64,
) -> Result<RoutedIngestMappedResponse, Status> {
    let bind = RoutedMappedBind {
        collection: String::new(),
        required_topology_generation: generation,
        bind: Some(bind()),
    };
    let message = |document| {
        Ok(RoutedIngestMappedRequest {
            payload: Some(routed_ingest_mapped_request::Payload::Document(document)),
        })
    };
    let documents: Vec<_> = documents().into_iter().map(message).collect();
    coordinator
        .routed_ingest_mapped_bound(bind, tokio_stream::iter(documents))
        .await
}

/// The rows of the node at `addr`.
async fn rows(addr: &str) -> u64 {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!(health.num_vectors, health.document_slots);
    health.document_slots
}

/// The first id each shard gave out in a write of [`documents`].
fn first_ids(answer: &RoutedIngestMappedResponse) -> Vec<u64> {
    assert!(answer.shards.iter().all(|shard| shard.added == 3));
    answer.shards.iter().map(|shard| shard.first_id).collect()
}

/// `refused` names shard `shard` at `addr`, and why.
fn assert_names(refused: &Status, shard: usize, addr: &str, why: &str) {
    let start = format!("shard {shard} ({addr}): ");
    let message = refused.message();
    assert!(
        message.starts_with(&start) && message.contains(why),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_write_is_refused_whole_while_another_shard_answers_for_one_of_its_shards() {
    let (analysis, _mock) = start_mock_analysis().await;
    for wrong in [0, 1] {
        let other = 1 - wrong;
        let right = node(&analysis, FIRST_IDS[other], "").await;
        let impostors = [
            node(&analysis, FIRST_IDS[other], "").await,
            node(&analysis, 2_000, "").await,
            node(&analysis, FIRST_IDS[wrong], "another").await,
        ];
        for impostor in &impostors {
            let mut addrs = [&right, &right];
            addrs[wrong] = impostor;
            let coordinator = fleet(addrs, FIRST_IDS.map(Some));
            let refused = write(&coordinator, GENERATION).await.unwrap_err();
            assert_eq!(refused.code(), Code::Unavailable);
            assert_names(&refused, wrong, impostor, "but this node is the shard");
            assert_eq!(rows(impostor).await, 0);
            assert_eq!(rows(&right).await, 0, "not even its own documents");

            // The map with the right address takes the same write.
            let own = node(&analysis, FIRST_IDS[wrong], "").await;
            let fresh = node(&analysis, FIRST_IDS[other], "").await;
            let mut addrs = [&fresh, &fresh];
            addrs[wrong] = &own;
            let next = routes(addrs, FIRST_IDS);
            coordinator
                .reload_topology(GENERATION + 1, next, None)
                .unwrap();
            let answer = write(&coordinator, GENERATION + 1).await.unwrap();
            assert_eq!(first_ids(&answer), FIRST_IDS);
            assert_eq!((rows(&own).await, rows(&fresh).await), (3, 3));
        }
    }
}

/// The shard is there when the coordinator asks for its vector backend, and
/// a node of another shard is there when the documents come.
#[tokio::test]
async fn a_node_that_takes_the_address_in_the_middle_of_a_write_stores_none_of_it() {
    let (analysis, _mock) = start_mock_analysis().await;
    let first = node(&analysis, FIRST_IDS[0], "").await;
    let faults = Faults::default();
    let own = NodeServiceImpl::new(None, config(&analysis, FIRST_IDS[1], ""));
    let (second, _server) = serve_faulty(own, faults.clone()).await;
    seed_calibration(&second).await;
    let coordinator = fleet([&first, &second], FIRST_IDS.map(Some));

    let swap = faults.clone();
    let impostor = NodeServiceImpl::new(None, config(&analysis, FIRST_IDS[0], ""));
    faults.change_after("IngestMapped", 0, async move { swap.restart_as(impostor) });
    let refused = write(&coordinator, GENERATION).await.unwrap_err();
    assert!(faults.changed(), "the other node took the address");
    // The first shard has its part, so the same write must not come again.
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_names(&refused, 1, &second, "but this node is the shard");
    let told = routed_write_failure(&refused).unwrap().shards;
    let told: Vec<_> = told.iter().map(|it| (it.outcome(), it.added)).collect();
    assert_eq!(told, [(Outcome::Stored, 3), (Outcome::NothingStored, 0)]);
    assert_eq!((rows(&first).await, rows(&second).await), (3, 0));
}

#[tokio::test]
async fn a_write_is_refused_by_a_node_that_does_not_check_which_shard_is_meant() {
    let (analysis, _mock) = start_mock_analysis().await;
    let first = node(&analysis, FIRST_IDS[0], "").await;
    // It is the right shard. It cannot say so, and nothing would show if it
    // were not.
    let older = NodeServiceImpl::new(None, config(&analysis, FIRST_IDS[1], ""));
    let (second, _server) = serve_older(older).await;
    seed_calibration(&second).await;
    let coordinator = fleet([&first, &second], FIRST_IDS.map(Some));
    let refused = write(&coordinator, GENERATION).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_names(&refused, 1, &second, "does not say which shard it is");
    assert_eq!((rows(&first).await, rows(&second).await), (0, 0));
}

/// What a node says it is cannot stand in for the map: a wrong node says so
/// too.
#[tokio::test]
async fn a_write_needs_the_first_id_of_every_shard_from_the_map() {
    let (analysis, _mock) = start_mock_analysis().await;
    let first = node(&analysis, FIRST_IDS[0], "").await;
    let second = node(&analysis, FIRST_IDS[1], "").await;
    let coordinator = fleet([&first, &second], [Some(FIRST_IDS[0]), None]);
    let refused = write(&coordinator, GENERATION).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    let why = format!("does not state the first id of shard 1 ({second})");
    assert!(refused.message().contains(&why), "{refused:?}");
    assert_eq!((rows(&first).await, rows(&second).await), (0, 0));

    let next = routes([&first, &second], FIRST_IDS);
    coordinator
        .reload_topology(GENERATION + 1, next, None)
        .unwrap();
    let answer = write(&coordinator, GENERATION + 1).await.unwrap();
    assert_eq!(first_ids(&answer), FIRST_IDS);
}

/// A shard rebuilt on other ids, at a new address or at its old one: the map
/// that states the new ids takes writes again, and no longer lets the old
/// node have them.
#[tokio::test]
async fn a_shard_with_new_ids_takes_writes_once_the_map_states_them() {
    let (analysis, _mock) = start_mock_analysis().await;
    let first = node(&analysis, FIRST_IDS[0], "").await;
    let faults = Faults::default();
    let old = NodeServiceImpl::new(None, config(&analysis, FIRST_IDS[1], ""));
    let (second, _server) = serve_faulty(old, faults.clone()).await;
    seed_calibration(&second).await;
    let coordinator = fleet([&first, &second], FIRST_IDS.map(Some));
    let answer = write(&coordinator, GENERATION).await.unwrap();
    assert_eq!(first_ids(&answer), FIRST_IDS);

    // The map states the new ids, and the old node still answers.
    let moved = [FIRST_IDS[0], 5_000];
    let next = routes([&first, &second], moved);
    coordinator
        .reload_topology(GENERATION + 1, next, None)
        .unwrap();
    let refused = write(&coordinator, GENERATION + 1).await.unwrap_err();
    assert_names(&refused, 1, &second, "but this node is the shard");
    assert_eq!(rows(&second).await, 3);

    // The rebuilt shard comes up at the same address.
    faults.restart_as(NodeServiceImpl::new(None, config(&analysis, 5_000, "")));
    seed_calibration(&second).await;
    let answer = write(&coordinator, GENERATION + 1).await.unwrap();
    assert_eq!(first_ids(&answer), [3, 5_000]);
}

/// The vector backend set on every shard is set on the shards of the map
/// only, not on another collection's node at one of their addresses.
#[tokio::test]
async fn a_broadcast_vector_backend_skips_a_node_that_is_another_shard() {
    let (analysis, _mock) = start_mock_analysis().await;
    let empty =
        |slot_offset, collection| start_empty_node(config(&analysis, slot_offset, collection));
    let (first, _server) = empty(FIRST_IDS[0], "").await;
    let (impostor, _server) = empty(FIRST_IDS[1], "another").await;
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &unit_vectors(64, DIM, 7));
    let backend =
        pipestream_search::harness::embedded_broadcast_request(DIM, BIT_WIDTH, &shift, &scale, "");
    let configured = |addr: String| async move {
        let mut client = NodeServiceClient::connect(addr).await.unwrap();
        let backend = client
            .get_vector_backend(GetVectorBackendRequest::default())
            .await;
        backend.unwrap().into_inner().descriptor.is_some()
    };

    let named = fleet([&first, &impostor], FIRST_IDS.map(Some));
    let results = named.fanout_vector_backend(&backend).await;
    assert!(results[0].ok, "{}", results[0].error);
    assert!(!results[1].ok);
    let why = "but this node is the shard whose ids start at 1000 in collection \"another\"";
    assert!(results[1].error.contains(why), "{}", results[1].error);
    assert!(configured(first.clone()).await);
    assert!(!configured(impostor.clone()).await);

    // Without the first ids the call goes to the address, as before.
    let unnamed = fleet([&first, &impostor], [None, None]);
    let results = unnamed.fanout_vector_backend(&backend).await;
    assert!(results.iter().all(|result| result.ok));
    assert!(configured(impostor).await);
}
