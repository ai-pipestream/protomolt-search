//! A mapped bind states the embedding its vector field holds, and the shard
//! refuses every bind and vector that disagrees with it.

use super::*;
use pipestream_search::pb::{VectorEmbedding, VectorEmbeddingSimilarity};

fn bind_with(embedding: Option<VectorEmbedding>) -> MappedBind {
    MappedBind {
        vector_embedding: embedding,
        ..bind()
    }
}

#[tokio::test]
async fn a_bind_without_a_complete_embedding_is_refused() {
    let (analysis, _mock) = start_mock_analysis().await;
    let (addr, _node) = start_empty_node(case_node_config(analysis)).await;
    let stated = case_embedding();
    let cases = [
        (None, "vector_embedding is required"),
        (
            Some(VectorEmbedding {
                model: String::new(),
                ..stated.clone()
            }),
            "exact model id",
        ),
        (
            Some(VectorEmbedding {
                model: "case model".into(),
                ..stated.clone()
            }),
            "no whitespace or control characters",
        ),
        (
            Some(VectorEmbedding {
                model: "m".repeat(257),
                ..stated.clone()
            }),
            "1 to 256 bytes",
        ),
        (
            Some(VectorEmbedding {
                dims: 0,
                ..stated.clone()
            }),
            "positive dimension",
        ),
        (
            Some(VectorEmbedding {
                similarity: VectorEmbeddingSimilarity::Unspecified as i32,
                ..stated.clone()
            }),
            "explicit similarity",
        ),
        (
            Some(VectorEmbedding {
                similarity: VectorEmbeddingSimilarity::Cosine as i32,
                ..stated.clone()
            }),
            "COSINE requires normalize",
        ),
    ];
    for (embedding, needle) in cases {
        let refused = send(&addr, bind_with(embedding), vec![doc(0).encode()])
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{needle}");
        assert!(refused.message().contains(needle), "{refused}");
    }
    // Nothing was bound by a refused bind.
    send(&addr, bind(), vec![doc(0).encode()]).await.unwrap();
}

#[tokio::test]
async fn a_bound_shard_refuses_another_model_dimension_or_similarity() {
    let (analysis, _mock) = start_mock_analysis().await;
    let (addr, _node) = start_empty_node(case_node_config(analysis)).await;
    seed_calibration(&addr).await;
    send(&addr, bind(), vec![doc(0).encode()]).await.unwrap();
    let stated = case_embedding();
    let others = [
        VectorEmbedding {
            model: "another-model".into(),
            ..stated.clone()
        },
        VectorEmbedding {
            dims: stated.dims * 2,
            ..stated.clone()
        },
        VectorEmbedding {
            similarity: VectorEmbeddingSimilarity::MaxInnerProduct as i32,
            ..stated.clone()
        },
        VectorEmbedding {
            normalize: true,
            ..stated.clone()
        },
    ];
    for other in others {
        let refused = send(&addr, bind_with(Some(other.clone())), vec![doc(1).encode()])
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{other:?}");
        let needle = "the vector field binding or its embedding differs";
        assert!(refused.message().contains(needle), "{refused}");
    }
    // The same embedding binds again.
    let again = send(&addr, bind(), vec![doc(1).encode()]).await.unwrap();
    assert_eq!(again.total, 2);
}

#[tokio::test]
async fn a_vector_that_is_not_the_bound_embeddings_is_refused() {
    let (analysis, _mock) = start_mock_analysis().await;
    let (addr, _node) = start_empty_node(case_node_config(analysis)).await;
    seed_calibration(&addr).await;
    let normalized = bind_with(Some(VectorEmbedding {
        normalize: true,
        ..case_embedding()
    }));
    let mut short = doc(0);
    short.embedding.pop();
    expect_refusal(
        send(&addr, normalized.clone(), vec![short.encode()]).await,
        "the vector has 7 floats; model \"case-model\" is bound at 8 dimensions",
    );
    let mut long = doc(0);
    long.embedding.iter_mut().for_each(|value| *value *= 2.0);
    expect_refusal(
        send(&addr, normalized.clone(), vec![long.encode()]).await,
        "is bound as normalized, so every vector must have unit length",
    );
    // The fixture's own vectors are unit length.
    let accepted = send(&addr, normalized, vec![doc(0).encode()])
        .await
        .unwrap();
    assert_eq!(accepted.added, 1);
}

#[tokio::test]
async fn a_replica_does_not_take_a_binding_without_its_embedding() {
    let (analysis, _mock) = start_mock_analysis().await;
    let (addr, _node) = start_empty_node(case_node_config(analysis)).await;
    let stored = expected_binding();
    let derived = derive_plan(&case_set(), "law.v1.Case")
        .unwrap()
        .vector_binding
        .unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let mut request = pipestream_search::pb::ApplyWalBindingRequest {
        plan_fingerprint: stored.plan_fingerprint.clone(),
        body_path: stored.body_path.clone(),
        materialize_sha: stored.materialize_sha.clone(),
        analysis_sha: stored.analysis_sha.clone(),
        analysis_contract: stored.analysis_contract.clone(),
        vector_binding: derived.encode_to_vec(),
        index_contract: stored.index_contract.clone(),
        collection: String::new(),
    };
    let refused = client.apply_wal_binding(request.clone()).await.unwrap_err();
    assert!(
        refused.message().contains("carries no embedding"),
        "{refused}"
    );
    request.vector_binding = stored.vector_binding.clone();
    client.apply_wal_binding(request).await.unwrap();
}

#[tokio::test]
async fn a_bind_the_shards_vector_store_cannot_hold_is_refused() {
    let (analysis, _mock) = start_mock_analysis().await;
    let (addr, _node) = start_empty_node(case_node_config(analysis)).await;
    seed_calibration(&addr).await;
    let wider = bind_with(Some(VectorEmbedding {
        dims: 2 * DIM as u32,
        ..case_embedding()
    }));
    let refused = send(&addr, wider, vec![doc(0).encode()]).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    let needle = "the shard's vector store has 8 dimensions, but the embedding the shard \
        holds is 16 dimensions";
    assert!(refused.message().contains(needle), "{refused}");
    // The refused bind was not recorded: the model's own dimension binds.
    send(&addr, bind(), vec![doc(0).encode()]).await.unwrap();
}

/// The model `case_embedding` names.
const CASE_MODEL: &str = "case-model";

async fn add_vectors(
    addr: &str,
    model: &str,
    vectors: Vec<f32>,
    dim: u32,
) -> Result<(), tonic::Status> {
    let client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    let batch = pipestream_search::pb::AddVectorsRequest::vectors_only(vectors, dim, model);
    pipestream_search::harness::add_vectors(&client, tokio_stream::iter([batch]))
        .await
        .map(|_| ())
}

#[tokio::test]
async fn vectors_written_outside_a_mapped_stream_are_held_to_the_embedding() {
    let (analysis, _mock) = start_mock_analysis().await;
    let (addr, _node) = start_empty_node(case_node_config(analysis)).await;
    seed_calibration(&addr).await;
    let normalized = bind_with(Some(VectorEmbedding {
        normalize: true,
        ..case_embedding()
    }));
    send(&addr, normalized, vec![doc(0).encode()])
        .await
        .unwrap();
    let doubled: Vec<f32> = doc(1).embedding.iter().map(|value| value * 2.0).collect();
    let refused = add_vectors(&addr, CASE_MODEL, doubled, DIM as u32)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert!(refused.message().contains("unit length"), "{refused}");
    let refused = add_vectors(&addr, CASE_MODEL, vec![0.5; 4], 4)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    let needle = "batch dim 4 is not the 8 dimensions of the embedding the shard holds";
    assert!(refused.message().contains(needle), "{refused}");
}

#[tokio::test]
async fn a_bound_shard_takes_no_vector_store_of_another_width() {
    let (analysis, _mock) = start_mock_analysis().await;
    let (addr, _node) = start_empty_node(case_node_config(analysis)).await;
    // A bind with no documents leaves a bound shard with no vector store.
    send(&addr, bind(), Vec::new()).await.unwrap();
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let narrow =
        pipestream_search::harness::embedded_backend_request(4, BIT_WIDTH, &[-1.0; 4], &[0.5; 4]);
    let refused = client.configure_vector_backend(narrow).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    let needle = "a vector store of 4 dimensions cannot hold the embedding the shard holds";
    assert!(refused.message().contains(needle), "{refused}");
    seed_calibration(&addr).await;
    send(&addr, bind(), vec![doc(0).encode()]).await.unwrap();
}

#[tokio::test]
async fn a_matryoshka_shard_stores_the_bound_embedding_at_its_active_prefix() {
    let (analysis, _mock) = start_mock_analysis().await;
    let config = NodeConfig {
        matryoshka_active_dim: Some(8),
        ..case_node_config(analysis)
    };
    let (addr, _node) = start_empty_node(config).await;
    // The bind states the model's 16 dimensions; the store holds 8 of them.
    let wide = bind_with(Some(VectorEmbedding::dot_product("wide-model", 16)));
    let wide_doc = |i: usize| {
        let mut wide = doc(i);
        wide.embedding = vec![0.25; 16];
        wide.encode()
    };
    send(&addr, wide.clone(), vec![wide_doc(0)]).await.unwrap();
    let again = send(&addr, wide, vec![wide_doc(1)]).await.unwrap();
    assert_eq!(again.total, 2);
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let read = pipestream_search::pb::GetVectorBackendRequest::default();
    let backend = client.get_vector_backend(read).await.unwrap().into_inner();
    assert_eq!(
        (backend.descriptor.unwrap().dim, backend.num_vectors),
        (8, 2)
    );
    // Neither the model's width nor the stored prefix: refused by name.
    let refused = add_vectors(&addr, "wide-model", vec![0.5; 6], 6)
        .await
        .unwrap_err();
    let needle = "batch dim 6 is not the 16 dimensions of the embedding the shard holds";
    assert!(refused.message().contains(needle), "{refused}");
}

/// A node that states `embedding` for its vector field.
fn stating(analysis: String, embedding: VectorEmbedding) -> NodeConfig {
    NodeConfig {
        vector_embedding: Some(embedding),
        ..case_node_config(analysis)
    }
}

#[tokio::test]
async fn a_bind_whose_embedding_differs_from_the_one_the_node_states_is_refused() {
    let (analysis, _mock) = start_mock_analysis().await;
    let other = VectorEmbedding::dot_product("other-model", DIM as u32);
    let (addr, _node) = start_empty_node(stating(analysis, other)).await;
    seed_calibration(&addr).await;
    let refused = send(&addr, bind(), vec![doc(0).encode()])
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    for needle in ["\"case-model\"", "\"other-model\"", "--vector-embedding"] {
        assert!(refused.message().contains(needle), "{refused}");
    }
}

#[tokio::test]
async fn an_unbound_node_holds_its_vectors_to_the_embedding_it_states_and_reports_it() {
    let (analysis, _mock) = start_mock_analysis().await;
    let stated = VectorEmbedding {
        normalize: true,
        ..case_embedding()
    };
    let (addr, _node) = start_empty_node(stating(analysis, stated.clone())).await;
    seed_calibration(&addr).await;
    let wide = add_vectors(
        &addr,
        CASE_MODEL,
        unit_vectors(1, 2 * DIM, 3),
        2 * DIM as u32,
    )
    .await;
    let refused = wide.unwrap_err();
    assert!(
        refused.message().contains("is not the 8 dimensions"),
        "{refused}"
    );
    let long: Vec<f32> = unit_vectors(1, DIM, 3).iter().map(|v| v * 2.0).collect();
    let refused = add_vectors(&addr, CASE_MODEL, long, DIM as u32)
        .await
        .unwrap_err();
    assert!(refused.message().contains("unit length"), "{refused}");
    add_vectors(&addr, CASE_MODEL, unit_vectors(1, DIM, 3), DIM as u32)
        .await
        .unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let backend = client
        .get_vector_backend(pipestream_search::pb::GetVectorBackendRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(backend.vector_embedding, Some(stated.clone()));
    let health = client
        .health(pipestream_search::pb::HealthRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(health.vector_embedding, Some(stated));
}

#[tokio::test]
async fn a_node_that_states_nothing_reports_the_bound_embedding() {
    let (analysis, _mock) = start_mock_analysis().await;
    let (addr, _node) = start_empty_node(case_node_config(analysis)).await;
    seed_calibration(&addr).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let report = |client: &mut NodeServiceClient<_>| {
        let mut client = client.clone();
        async move {
            client
                .get_vector_backend(pipestream_search::pb::GetVectorBackendRequest::default())
                .await
                .unwrap()
                .into_inner()
                .vector_embedding
        }
    };
    assert_eq!(report(&mut client).await, None);
    send(&addr, bind(), vec![doc(0).encode()]).await.unwrap();
    assert_eq!(report(&mut client).await, Some(case_embedding()));
}

/// A shard filled through a mapping states its binding's embedding. A node
/// that states another takes no image of it, and does not open its files:
/// a copy there would be ready and could take over, and then answer no
/// vector read under either name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mapped_shard_is_not_copied_to_or_opened_by_a_node_of_another_model() {
    use pipestream_search::pb::{install_snapshot_from_request, InstallSnapshotFromRequest};
    let (analysis, _mock) = start_mock_analysis().await;
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("mapped-image-other-model-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let config = |name: &str, model: VectorEmbedding| NodeConfig {
        index_path: Some(root.join(name)),
        wal: true,
        vector_embedding: Some(model),
        ..case_node_config(analysis.clone())
    };
    let other = VectorEmbedding {
        model: "another-model".into(),
        ..case_embedding()
    };
    let (source, source_node) = start_empty_node(config("source.tv", case_embedding())).await;
    seed_calibration(&source).await;
    send(&source, bind(), (0..4).map(|i| doc(i).encode()).collect())
        .await
        .unwrap();
    let mut client = NodeServiceClient::connect(source.clone()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    let (receiver, _receiver) = start_empty_node(config("receiver.tv", other.clone())).await;
    let refused = pipestream_search::snapshot::install_snapshot_from(
        &receiver,
        InstallSnapshotFromRequest {
            source: Some(install_snapshot_from_request::Source::PeerAddr(
                source.clone(),
            )),
            ..Default::default()
        },
    )
    .await
    .expect_err("an image bound to the case model on a node of another model");
    let message = refused.message();
    assert!(
        message.contains(&case_embedding().model) && message.contains("another-model"),
        "{message}"
    );
    let mut client = NodeServiceClient::connect(receiver).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap().into_inner();
    assert_eq!(health.num_vectors, 0);
    source_node.abort();
    let _ = source_node.await;
    // The source's own files, opened as a copy the plane placed would be.
    let error =
        match pipestream_search::node::NodeServiceImpl::open(config("source.tv", other), None) {
            Ok(_) => panic!("a node of another model opened the mapped shard"),
            Err(error) => error,
        };
    assert!(
        error.contains(&case_embedding().model) && error.contains("another-model"),
        "{error}"
    );
    let _ = std::fs::remove_dir_all(&root);
}
