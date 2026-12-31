//! Clocked WAL replica catch-up and stable-key routed mapped ingest.

use super::*;

#[tokio::test]
async fn clocked_wal_catches_a_replica_up_idempotently_and_preserves_the_binding() {
    let (analysis, _mock) = start_mock_analysis().await;
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("tvmapped_replication_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let (primary, primary_handle) = start_empty_node(NodeConfig {
        index_path: Some(root.join("primary.tv")),
        wal: true,
        ..case_node_config(analysis.clone())
    })
    .await;
    let (replica, replica_handle) = start_empty_node(NodeConfig {
        index_path: Some(root.join("replica.tv")),
        wal: true,
        ..case_node_config(analysis)
    })
    .await;
    seed_calibration(&primary).await;
    seed_calibration(&replica).await;

    let key = b"law.v1.Case/case-0".to_vec();
    let mut client = NodeServiceClient::connect(primary.clone()).await.unwrap();
    let response = client
        .ingest_mapped(tokio_stream::iter([
            IngestMappedRequest {
                payload: Some(ingest_mapped_request::Payload::Bind(bind())),
            },
            IngestMappedRequest {
                payload: Some(ingest_mapped_request::Payload::RoutedDocument(
                    RoutedMappedDocument {
                        stable_key: key.clone(),
                        document: doc(0).encode(),
                    },
                )),
            },
        ]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.added, 1);

    let first =
        pipestream_search::replication::sync_once(&pipestream_search::replication::ReplicaCursor {
            primary: primary.clone(),
            replica: replica.clone(),
            ..Default::default()
        })
        .await
        .expect("first catch-up");
    assert!(first.clock > 0);
    let replica_clock_after_first = NodeServiceClient::connect(replica.clone())
        .await
        .unwrap()
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner()
        .wal_high_watermark;
    let second = pipestream_search::replication::sync_once(&first)
        .await
        .expect("idempotent empty catch-up");
    assert!(second.clock >= first.clock);

    let mut replica_client = NodeServiceClient::connect(replica.clone()).await.unwrap();
    for extra in [false, true] {
        let error = replica_client
            .add_documents(tokio_stream::iter([
                pipestream_search::pb::AddDocumentsRequest {
                    text: "rogue".into(),
                    analysis: extra.then(pipestream_search::analyzer::body_spec),
                    fields: if extra {
                        vec![pipestream_search::pb::DocumentField {
                            field: "meta_author".into(),
                            text: "rogue".into(),
                            analysis: None,
                        }]
                    } else {
                        Vec::new()
                    },
                    ..Default::default()
                },
            ]))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(
            error.message().contains("explicit mapped binding"),
            "{error}"
        );
    }

    let source = NodeServiceClient::connect(primary)
        .await
        .unwrap()
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner();
    let target = NodeServiceClient::connect(replica)
        .await
        .unwrap()
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(source.num_vectors, target.num_vectors);
    assert_eq!(source.document_slots, target.document_slots);
    assert_eq!(source.scoring_fingerprint, target.scoring_fingerprint);
    assert_eq!(target.wal_high_watermark, replica_clock_after_first);
    let replica_store = pipestream_search::postings::Bm25Store::load(
        &common::catalog::segment_bm25(&root.join("replica.tv"), 0),
    )
    .unwrap();
    let generation = pipestream_search::reshard::resolve_gen(&pipestream_search::wal::wal_dir(
        &root.join("primary.tv"),
    ))
    .unwrap();
    let source_binding = pipestream_search::reshard::read_generation_binding(&generation)
        .unwrap()
        .unwrap();
    assert_eq!(source_binding, expected_binding());
    assert_eq!(replica_store.binding(), Some(&source_binding));
    assert_eq!(
        replica_store.protobuf_source(0).unwrap(),
        Some((
            ProtobufSource {
                descriptor_set: case_set(),
                message_type: "law.v1.Case".into(),
                payload: doc(0).encode(),
            },
            None
        ))
    );

    primary_handle.abort();
    replica_handle.abort();
    std::fs::remove_dir_all(&root).ok();
}

pub(crate) const SPLIT: u64 = u64::MAX / 2;
pub(crate) const FIRST_IDS: [u64; 2] = [0, 1_000];

/// Two shards that halve the hash space, behind a served coordinator at
/// topology generation 10.
pub(crate) struct RoutedPair {
    pub(crate) nodes: Vec<String>,
    coordinator: CoordinatorServiceImpl,
    pub(crate) client: SearchServiceClient<tonic::transport::Channel>,
}

/// Two empty nodes, and the analysis service that they use.
pub(crate) async fn routed_nodes() -> (Vec<String>, String) {
    let (analysis, _mock) = start_mock_analysis().await;
    let mut nodes = Vec::new();
    for slot_offset in FIRST_IDS {
        let (addr, _server) = start_empty_node(NodeConfig {
            slot_offset,
            ..case_node_config(analysis.clone())
        })
        .await;
        seed_calibration(&addr).await;
        nodes.push(addr);
    }
    (nodes, analysis)
}

impl RoutedPair {
    async fn start() -> Self {
        let (nodes, analysis) = routed_nodes().await;
        Self::over(nodes, analysis).await
    }

    pub(crate) async fn over(nodes: Vec<String>, analysis: String) -> Self {
        let coordinator = CoordinatorServiceImpl::new(nodes.clone())
            .with_topology_generation(10)
            .with_bm25(Some(analysis), Default::default())
            .with_slot_offsets(FIRST_IDS.map(Some).to_vec())
            .unwrap()
            .with_hot_topology(vec![Some((0, SPLIT)), Some((SPLIT + 1, u64::MAX))])
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(CoordinatorServiceImpl::into_server(
                    coordinator.clone(),
                    pipestream_search::MAX_MESSAGE_BYTES,
                ))
                .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener)),
        );
        Self {
            nodes,
            coordinator,
            client: SearchServiceClient::connect(addr).await.unwrap(),
        }
    }
}

/// The opening message of a routed write.
pub(crate) fn routed_bind(generation: u64, bind: MappedBind) -> RoutedIngestMappedRequest {
    RoutedIngestMappedRequest {
        payload: Some(routed_ingest_mapped_request::Payload::Bind(
            RoutedMappedBind {
                collection: String::new(),
                required_topology_generation: generation,
                bind: Some(bind),
            },
        )),
    }
}

#[tokio::test]
async fn routed_mapped_ingest_uses_stable_keys_and_requires_one_generation() {
    let mut pair = RoutedPair::start().await;
    let mut keys: [Option<Vec<u8>>; 2] = [None, None];
    for candidate in 0..10_000u64 {
        let key = format!("law.v1.Case/case-{candidate}").into_bytes();
        let shard = usize::from(pipestream_search::coordinator::stable_routing_hash(&key) > SPLIT);
        keys[shard].get_or_insert(key);
        if keys.iter().all(Option::is_some) {
            break;
        }
    }
    let document = |(i, key): (usize, Option<Vec<u8>>)| RoutedIngestMappedRequest {
        payload: Some(routed_ingest_mapped_request::Payload::Document(
            RoutedMappedDocument {
                stable_key: key.unwrap(),
                document: doc(i).encode(),
            },
        )),
    };
    let mut stream = vec![routed_bind(10, bind())];
    stream.extend(keys.into_iter().enumerate().map(document));
    let written = pair.client.routed_ingest_mapped(tokio_stream::iter(stream));
    let response = written.await.unwrap().into_inner();
    assert_eq!(response.served_topology_generation, 10);
    assert_eq!(response.added, 2);
    assert_eq!(response.shards.len(), 2);
    assert!(response.shards.iter().all(|shard| shard.added == 1));
    for addr in &pair.nodes {
        let mut node = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let health = node.health(HealthRequest {}).await.unwrap().into_inner();
        assert_eq!(health.num_vectors, 1);
        assert_eq!(health.document_slots, 1);
    }

    // A routed bind states its embedding even when it routes no document.
    let unstated = MappedBind {
        vector_embedding: None,
        ..bind()
    };
    let stream = tokio_stream::iter([routed_bind(10, unstated)]);
    let refused = pair.client.routed_ingest_mapped(stream).await;
    let error = refused.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("vector_embedding is required"));

    let stream = tokio_stream::iter([routed_bind(9, bind())]);
    let refused = pair.client.routed_ingest_mapped(stream).await;
    assert_eq!(refused.unwrap_err().code(), tonic::Code::FailedPrecondition);
}

#[tokio::test]
async fn a_routed_write_waits_for_a_frozen_topology_and_does_not_cross_into_the_next() {
    let pair = RoutedPair::start().await;
    let freeze = FreezeTopologyWritesRequest {
        collection: String::new(),
        required_topology_generation: 10,
    };
    let frozen = SearchService::freeze_topology_writes(&pair.coordinator, Request::new(freeze));
    let cutover_token = frozen.await.unwrap().into_inner().cutover_token;
    let mut waiting_client = pair.client.clone();
    let waiting = tokio::spawn(async move {
        let stream = tokio_stream::iter([routed_bind(10, bind())]);
        waiting_client.routed_ingest_mapped(stream).await
    });
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(!waiting.is_finished(), "routed write crossed the freeze");
    let ranges = [(0, SPLIT), (SPLIT + 1, u64::MAX)];
    let shard = |shard: usize| PublishedTopologyShard {
        addr: pair.nodes[shard].clone(),
        replica: String::new(),
        hash_lo: ranges[shard].0,
        hash_hi: ranges[shard].1,
        has_placement: false,
        placement: 0,
        slot_offset: Some(FIRST_IDS[shard]),
    };
    SearchService::publish_topology(
        &pair.coordinator,
        Request::new(PublishTopologyRequest {
            collection: String::new(),
            placement: None,
            cutover_token,
            generation: 11,
            shards: vec![shard(0), shard(1)],
        }),
    )
    .await
    .unwrap();
    let error = waiting.await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("generation 11"));
}

#[tokio::test]
async fn a_stored_binding_without_an_analysis_contract_still_replicates() {
    let (analysis, mock) = start_mock_analysis().await;
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "tvmapped_replication_contractless_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let mut nodes = Vec::new();
    for name in ["primary.tv", "replica.tv"] {
        nodes.push(
            start_empty_node(NodeConfig {
                index_path: Some(root.join(name)),
                wal: true,
                ..case_node_config(analysis.clone())
            })
            .await,
        );
    }
    let stored = pipestream_search::postings::StoredBinding {
        analysis_sha: String::new(),
        analysis_contract: Vec::new(),
        ..expected_binding()
    };
    NodeServiceClient::connect(nodes[0].0.clone())
        .await
        .unwrap()
        .apply_wal_binding(pipestream_search::pb::ApplyWalBindingRequest {
            plan_fingerprint: stored.plan_fingerprint.clone(),
            body_path: stored.body_path.clone(),
            vector_binding: stored.vector_binding.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    pipestream_search::replication::sync_once(&pipestream_search::replication::ReplicaCursor {
        primary: nodes[0].0.clone(),
        replica: nodes[1].0.clone(),
        ..Default::default()
    })
    .await
    .expect("catch-up of a binding without an analysis contract");
    for name in ["primary.tv", "replica.tv"] {
        let generation = pipestream_search::reshard::resolve_gen(&pipestream_search::wal::wal_dir(
            &root.join(name),
        ))
        .unwrap();
        let binding = pipestream_search::reshard::read_generation_binding(&generation)
            .unwrap()
            .unwrap();
        assert_eq!(binding, stored, "{name}");
    }
    // The replicated shard refuses a bind, which always carries a contract.
    let refused = send(&nodes[1].0, bind(), vec![]).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    for (_, node) in nodes {
        node.abort();
        let _ = node.await;
    }
    mock.abort();
    let _ = mock.await;
    let _ = std::fs::remove_dir_all(&root);
}
