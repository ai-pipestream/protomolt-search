//! Both raw hybrid legs must share the admitted field and document view,
//! including when a relay composes multiple levels of physical claims.
mod common;

use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::{
    coordinator::CoordinatorServiceImpl,
    harness::{serve_node, start_relay, start_relay_over},
    mapping::derive_plan,
    node::{Bm25Shard, NodeConfig, NodeServiceImpl},
    pb::{node_service_client::NodeServiceClient, node_service_server::NodeService, *},
    placement::{Placement, PlacementNodeConfig, PlacementTreeConfig},
    postings::{AnalyzedDoc, Bm25Store, StoredBinding},
    stats_identity::is_stale_stats_epoch,
    vector::{embedded_turbovec_config, VectorIndex},
    visibility::VisibilityScope,
};
use prost::Message;
use tonic::{Code, Request};

async fn leaf(offset: u64, different_binding: bool, empty: bool) -> NodeServiceImpl {
    let mut binding = pipestream_search::mapped_vector::bind(
        &derive_plan(
            include_bytes!("fixtures/vector-binding/descriptor.bin"),
            "vector_binding.Named",
        )
        .unwrap()
        .vector_binding
        .unwrap(),
        Some(&pipestream_search::pb::VectorEmbedding::dot_product(
            "test-model",
            16,
        )),
    )
    .unwrap();
    if different_binding {
        binding.plan_fingerprint = "b".repeat(64);
    }
    let mut store = Bm25Store::new().with_columns(
        pipestream_search::postings::ColumnKind::Facet,
        &["audience"],
    );
    store.set_binding(Some(StoredBinding {
        plan_fingerprint: binding.plan_fingerprint.clone(),
        body_path: "body".into(),
        vector_binding: binding.encode_to_vec(),
        ..Default::default()
    }));
    if !empty {
        for row in 0..3 {
            store.add_document(
                row,
                "word".into(),
                AnalyzedDoc::body(vec![("word".into(), 1, vec![(0, 4)])], 1),
            );
            store.set_facet(0, row, if row == 1 { "private" } else { "public" });
        }
    }
    let config = embedded_turbovec_config(4, &[0.0; 16], &[1.0; 16]).unwrap();
    let mut index = VectorIndex::from_backend_config(16, &config).unwrap();
    if !empty {
        // The fourth vector has no document metadata.
        index.add(&[0.25; 64], 16).unwrap();
    }
    let node = NodeServiceImpl::new(
        Some(index),
        NodeConfig {
            vector_field: "semantic".into(),
            slot_offset: offset,
            ..Default::default()
        },
    )
    .with_bm25(Some(Bm25Shard::Building(store)));
    if !empty {
        node.delete_documents(Request::new(DeleteDocumentsRequest {
            doc_ids: vec![offset + 2],
            ..Default::default()
        }))
        .await
        .unwrap();
    }
    node
}

async fn request_for(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
) -> ShardLegsRequest {
    let visibility = Some(DocumentVisibility {
        filter: pipestream_search::cel::compile_filter("audience == 'public'").unwrap(),
    });
    let stats = client
        .term_stats(TermStatsRequest {
            terms: vec!["word".into()],
            visibility: visibility.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    ShardLegsRequest {
        vector_field: "semantic".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: vec![0.25; 16],
        terms: vec!["word".into()],
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.doc_frequencies,
        expected_stats_epoch: stats.stats_epoch,
        expected_stats_incarnation: stats.stats_incarnation.clone(),
        read_context: Some(VectorReadContext {
            visibility,
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation,
        }),
        ..Default::default()
    }
}

fn bits(hits: &[RawLegHit]) -> Vec<(u64, u32)> {
    let mut values: Vec<_> = hits
        .iter()
        .map(|hit| (hit.doc_id, hit.score.to_bits()))
        .collect();
    values.sort_unstable();
    values
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fused_legs_preserve_view_binding_and_versions_through_nested_relays() {
    let mut addresses = Vec::new();
    let mut handles = Vec::new();
    for offset in [0, 100, 200] {
        let (address, handle) = serve_node(leaf(offset, false, false).await).await;
        addresses.push(address);
        handles.push(handle);
    }
    let (left, _, handle) = start_relay(addresses[..2].to_vec()).await;
    handles.push(handle);
    let (root, _, handle) = start_relay(vec![left, addresses[2].clone()]).await;
    handles.push(handle);
    let mut client = NodeServiceClient::connect(root).await.unwrap();
    let request = request_for(&mut client).await;
    let response = client
        .shard_legs(request.clone())
        .await
        .unwrap()
        .into_inner();
    let receipt = response.read_receipt.as_ref().unwrap();
    let context = request.read_context.as_ref().unwrap();
    assert_eq!(receipt.vector_binding.as_ref().unwrap().field, "semantic");
    assert_eq!(receipt.stats_epoch, request.expected_stats_epoch);
    assert_eq!(
        receipt.stats_incarnation,
        request.expected_stats_incarnation
    );
    VisibilityScope::new(context.visibility.as_ref())
        .unwrap()
        .validate_echo(
            &receipt.visibility_fingerprint,
            &receipt.visibility_columns_known,
        )
        .unwrap();
    assert_eq!(receipt.visibility_columns_known, vec![true]);
    assert_eq!(
        response
            .vector_hits
            .iter()
            .map(|hit| hit.doc_id)
            .collect::<Vec<_>>(),
        vec![0, 100, 200]
    );
    assert_eq!(
        response
            .bm25_hits
            .iter()
            .map(|hit| hit.doc_id)
            .collect::<Vec<_>>(),
        vec![0, 100, 200]
    );
    let mut flat_vector = Vec::new();
    let mut flat_lexical = Vec::new();
    for address in &addresses {
        let mut child = NodeServiceClient::connect(address.clone()).await.unwrap();
        let mut direct = request_for(&mut child).await;
        // Same global statistics, physical claims local to each child.
        direct.global_doc_count = request.global_doc_count;
        direct.global_total_doc_length = request.global_total_doc_length;
        direct.global_doc_frequencies = request.global_doc_frequencies.clone();
        let share = child.shard_legs(direct).await.unwrap().into_inner();
        flat_vector.extend(share.vector_hits);
        flat_lexical.extend(share.bm25_hits);
    }
    assert_eq!(bits(&response.vector_hits), bits(&flat_vector));
    assert_eq!(bits(&response.bm25_hits), bits(&flat_lexical));
    // A caller predicate cannot widen the authority view on either leg.
    let mut conflict = request.clone();
    conflict.filter = pipestream_search::cel::compile_filter("audience == 'private'").unwrap();
    let empty = client.shard_legs(conflict).await.unwrap().into_inner();
    assert!(empty.vector_hits.is_empty() && empty.bm25_hits.is_empty());
    assert!(empty.read_receipt.is_some());
    // Legs that carry no vector name no field, and the relays still compose
    // the bound shards' receipts.
    let mut unnamed = request.clone();
    unnamed.k = 0;
    unnamed.vector.clear();
    unnamed.vector_field.clear();
    let composed = client.shard_legs(unnamed).await.unwrap().into_inner();
    assert!(composed.read_receipt.is_some());
    for field in ["signal", "body", "missing"] {
        let mut empty = request.clone();
        empty.k = 0;
        empty.vector.clear();
        empty.terms.clear();
        empty.global_doc_frequencies.clear();
        empty.vector_field = field.into();
        assert_eq!(
            client.shard_legs(empty).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
    }
    // The nested read-context claim is independently fenced. Clearing the
    // legacy outer claim must not turn a stale admitted view into a new read.
    let mut child = NodeServiceClient::connect(addresses[0].clone())
        .await
        .unwrap();
    child
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![0],
            ..Default::default()
        })
        .await
        .unwrap();
    let mut stale = request;
    stale.expected_stats_epoch = 0;
    stale.expected_stats_incarnation.clear();
    assert_eq!(
        client.shard_legs(stale).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    for handle in handles {
        handle.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_relay_child_cannot_hide_an_incompatible_binding() {
    let (first, a) = serve_node(leaf(0, false, false).await).await;
    let (second, b) = serve_node(leaf(100, true, true).await).await;
    let (relay, _, c) = start_relay(vec![first, second]).await;
    let mut client = NodeServiceClient::connect(relay).await.unwrap();
    let request = request_for(&mut client).await;
    let error = client.shard_legs(request).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("binding"), "{error}");
    for handle in [a, b, c] {
        handle.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn candidate_lexical_scores_filter_before_scoring_and_compose_full_read_receipts() {
    let mut addresses = Vec::new();
    let mut handles = Vec::new();
    // Contiguous physical ranges are required for relay candidate routing.
    for offset in [0, 4, 8] {
        let (address, handle) = serve_node(leaf(offset, false, false).await).await;
        addresses.push(address);
        handles.push(handle);
    }
    let (left, _, handle) = start_relay(addresses[..2].to_vec()).await;
    handles.push(handle);
    let (root, _, handle) = start_relay(vec![left, addresses[2].clone()]).await;
    handles.push(handle);
    let mut client = NodeServiceClient::connect(root).await.unwrap();
    let legs = request_for(&mut client).await;
    let visibility = legs.read_context.as_ref().unwrap().visibility.clone();
    let scope = VisibilityScope::new(visibility.as_ref()).unwrap();
    let request = Bm25RescoreRequest {
        terms: legs.terms.clone(),
        global_doc_count: legs.global_doc_count,
        global_total_doc_length: legs.global_total_doc_length,
        global_doc_frequencies: legs.global_doc_frequencies.clone(),
        candidate_ids: (0..12).chain([0, 999]).collect(),
        expected_stats_epoch: legs.expected_stats_epoch,
        expected_stats_incarnation: legs.expected_stats_incarnation.clone(),
        visibility,
        ..Default::default()
    };
    let expected = client
        .shard_legs(legs)
        .await
        .unwrap()
        .into_inner()
        .bm25_hits;
    for ids in [request.candidate_ids.clone(), vec![0], vec![]] {
        let response = client
            .bm25_rescore(Bm25RescoreRequest {
                candidate_ids: ids.clone(),
                ..request.clone()
            })
            .await
            .unwrap()
            .into_inner();
        scope
            .validate_echo(
                &response.visibility_fingerprint,
                &response.visibility_columns_known,
            )
            .unwrap();
        assert_eq!(response.visibility_columns_known, vec![true]);
        assert_eq!(response.stats_epoch, request.expected_stats_epoch);
        assert_eq!(
            response.stats_incarnation,
            request.expected_stats_incarnation
        );
        assert_eq!(
            response
                .hits
                .iter()
                .map(|hit| (hit.doc_id, hit.score.to_bits()))
                .collect::<Vec<_>>(),
            expected
                .iter()
                .filter(|hit| ids.contains(&hit.doc_id))
                .map(|hit| (hit.doc_id, hit.score.to_bits()))
                .collect::<Vec<_>>()
        );
    }
    assert_eq!(
        expected.iter().map(|hit| hit.doc_id).collect::<Vec<_>>(),
        vec![0, 4, 8]
    );
    let mut child = NodeServiceClient::connect(addresses[0].clone())
        .await
        .unwrap();
    let direct_stats = request_for(&mut child).await;
    let direct = Bm25RescoreRequest {
        expected_stats_epoch: direct_stats.expected_stats_epoch,
        expected_stats_incarnation: direct_stats.expected_stats_incarnation,
        candidate_ids: vec![],
        ..request.clone()
    };
    for bad in [
        Bm25RescoreRequest {
            b: 1.5,
            ..direct.clone()
        },
        Bm25RescoreRequest {
            visibility: Some(DocumentVisibility { filter: None }),
            ..direct.clone()
        },
    ] {
        assert_eq!(
            child.bm25_rescore(bad).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    child
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![0],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        child.bm25_rescore(direct).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        client
            .bm25_rescore(Bm25RescoreRequest {
                candidate_ids: vec![],
                ..request
            })
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    for handle in handles {
        handle.abort();
    }
}

/// A relay whose first child holds no `staff` rows by its placement, and
/// says nothing of the second.
async fn placed_relay(children: Vec<String>) -> String {
    let node = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.into(),
        cel: cel.map(str::to_string),
        shards: 1,
        ..Default::default()
    };
    let known = node("known", Some("audience in ['public', 'private']"));
    let tree = PlacementTreeConfig {
        column: "placement".into(),
        level_bits: 0,
        nodes: vec![known, node("rest", None)],
    };
    let placement = Placement::validate(&tree).unwrap();
    let codes = ["known", "rest"].map(|name| Some(placement.leaf_by_name(name).unwrap().code));
    let coordinator = CoordinatorServiceImpl::new(children)
        .with_topology_generation(1)
        .with_shard_pruning(true)
        .with_hot_topology_placed(vec![Some((0, u64::MAX)); 2], Some((tree, codes.to_vec())));
    start_relay_over(coordinator.unwrap()).await.0
}

/// A read receipt is every child's, so a relay asks also the child whose
/// rows the filter rules out. Without a receipt to give, it doesn't.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relay_that_owes_a_receipt_asks_a_child_its_filter_rules_out() {
    let first_faults = Faults::default();
    let (first, a) = serve_faulty(leaf(0, false, false).await, first_faults.clone()).await;
    let (second, b) = serve_node(leaf(100, false, false).await).await;
    let relay = placed_relay(vec![first.clone(), second]).await;
    let mut client = NodeServiceClient::connect(relay).await.unwrap();
    let request = ShardLegsRequest {
        filter: pipestream_search::cel::compile_filter("audience == 'staff'").unwrap(),
        ..request_for(&mut client).await
    };
    let scoped = client.shard_legs(request.clone()).await.unwrap();
    let scoped = scoped.into_inner();
    assert!(scoped.vector_hits.is_empty() && scoped.bm25_hits.is_empty());
    let receipt = scoped.read_receipt.expect("a receipt of both children");
    assert_eq!(receipt.stats_epoch, request.expected_stats_epoch);

    // The first child refuses. A search without a receipt needs only the
    // second, and one with a receipt fails.
    first_faults.refuse("ShardLegs", Code::Unavailable);
    let open = ShardLegsRequest {
        read_context: None,
        ..request.clone()
    };
    let error = client.shard_legs(request).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    let answer = client.shard_legs(open.clone()).await.unwrap().into_inner();
    assert!(answer.vector_hits.is_empty() && answer.read_receipt.is_none());

    // The first child's words count in the statistics of every score, so once
    // it changed they are out of date, though it gives no legs.
    let delete = DeleteDocumentsRequest {
        doc_ids: vec![1],
        ..Default::default()
    };
    let mut child = NodeServiceClient::connect(first).await.unwrap();
    child.delete_documents(delete).await.unwrap();
    let error = client.shard_legs(open).await.unwrap_err();
    assert!(is_stale_stats_epoch(&error), "{error}");
    for handle in [a, b] {
        handle.abort();
    }
}
