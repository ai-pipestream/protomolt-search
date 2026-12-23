mod common;

use pipestream_search::{
    analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND},
    coordinator::CoordinatorServiceImpl,
    node::NodeConfig,
    pb::{node_service_client::NodeServiceClient, search_service_server::SearchService, *},
    visibility::VisibilityScope,
};
use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{transport::Channel, Code, Status};

struct Fixture {
    address: String,
    root: std::path::PathBuf,
    client: NodeServiceClient<Channel>,
    task: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    field: String,
    context: VectorReadContext,
    binding: MappedVectorBinding,
    vector: Vec<f32>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

async fn fixture(coalesce: bool) -> Fixture {
    let binding = pipestream_search::mapped_vector::bind(
        &pipestream_search::mapping::derive_plan(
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
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "vector-scan-view-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir_all(root.parent().unwrap()).unwrap();
    std::fs::create_dir(&root).unwrap();
    let (addr, task) = common::start_empty_node(NodeConfig {
        vector_field: "semantic".into(),
        index_path: Some(root.join("shard.tv")),
        seal_tail_docs: 2,
        coalesce,
        slot_offset: 100,
        chunk_blocks: 1,
        facet_fields: vec!["audience".into()],
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let vectors = common::unit_vectors(4, 16, 64022);
    let vector = vectors[16..32].to_vec(); // the best match is private
    let (shift, scale) = common::fit_calibration(16, 4, &vectors);
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            16, 4, &shift, &scale,
        ))
        .await
        .unwrap();
    client
        .apply_wal_binding(ApplyWalBindingRequest {
            plan_fingerprint: binding.plan_fingerprint.clone(),
            body_path: "body".into(),
            vector_binding: binding.encode_to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    for (row, audience) in ["public", "private", "public"].into_iter().enumerate() {
        client
            .add_documents(tokio_stream::iter([AddDocumentsRequest {
                text: "word".into(),
                analysis: Some(body_spec()),
                lineage: Some(DocLineage {
                    parent_id: 42,
                    ..Default::default()
                }),
                facets: vec![FacetValue {
                    field: "audience".into(),
                    value: audience.into(),
                }],
                ..Default::default()
            }]))
            .await
            .unwrap();
        if row == 1 {
            client
                .add_vectors(tokio_stream::iter([AddVectorsRequest {
                    materialized_rows: Vec::new(),
                    dim: 16,
                    vectors: vectors[..32].to_vec(),
                }]))
                .await
                .unwrap();
        }
    }
    client
        .add_vectors(tokio_stream::iter([AddVectorsRequest {
            materialized_rows: Vec::new(),
            dim: 16,
            vectors: vectors[32..].to_vec(),
        }]))
        .await
        .unwrap();
    client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![102],
            ..Default::default()
        })
        .await
        .unwrap();
    let visibility = DocumentVisibility {
        filter: pipestream_search::cel::compile_filter("audience == 'public'").unwrap(),
    };
    let membership = client
        .resolve_vector_bitmap(VectorBitmapRequest {
            field: "semantic".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            visibility: Some(visibility.clone()),
        })
        .await
        .unwrap()
        .into_inner();
    Fixture {
        address: addr,
        root,
        client,
        task,
        binding,
        vector,
        field: "semantic".into(),
        context: VectorReadContext {
            visibility: Some(visibility),
            expected_stats_epoch: membership.stats_epoch,
            expected_stats_incarnation: membership.stats_incarnation,
        },
    }
}

fn check_receipt(receipt: &VectorReadReceipt, fixture: &Fixture) {
    assert_eq!(receipt.vector_binding.as_ref(), Some(&fixture.binding));
    assert_eq!(receipt.stats_epoch, fixture.context.expected_stats_epoch);
    assert_eq!(
        receipt.stats_incarnation,
        fixture.context.expected_stats_incarnation
    );
    VisibilityScope::new(fixture.context.visibility.as_ref())
        .unwrap()
        .validate_echo(
            &receipt.visibility_fingerprint,
            &receipt.visibility_columns_known,
        )
        .unwrap();
    assert_eq!(receipt.visibility_columns_known, vec![true]);
}

async fn shard_scan(
    fixture: &Fixture,
    context: Option<VectorReadContext>,
    collapse: bool,
    filter: &str,
) -> Result<(Option<VectorReadReceipt>, Vec<ScoredHit>), Status> {
    let mut client = fixture.client.clone();
    let mut stream = client
        .search_shard(tokio_stream::iter([SearchShardRequest {
            payload: Some(search_shard_request::Payload::Start(StartShardSearch {
                vector_field: fixture.field.clone(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector: fixture.vector.clone(),
                k: 10,
                collapse_parents: collapse,
                read_context: context.clone(),
                filter: pipestream_search::cel::compile_filter(filter).unwrap(),
                ..Default::default()
            })),
        }]))
        .await?
        .into_inner();
    let mut receipt = None;
    while let Some(frame) = match stream.message().await {
        Ok(frame) => frame,
        Err(error) => {
            assert!(receipt.is_none(), "refusal after scan output");
            return Err(error);
        }
    } {
        match frame.payload.unwrap() {
            search_shard_response::Payload::ReadReady(ready) => {
                assert!(context.is_some() && receipt.is_none());
                receipt = Some(ready);
            }
            search_shard_response::Payload::FloorUpdate(_) => {
                assert_eq!(receipt.is_some(), context.is_some(), "floor before receipt");
            }
            search_shard_response::Payload::Done(done) => {
                assert_eq!(
                    receipt.is_some(),
                    context.is_some(),
                    "completion before receipt"
                );
                assert!(stream.message().await?.is_none());
                return Ok((receipt, done.hits));
            }
        }
    }
    panic!("scan ended without completion")
}

async fn streaming_scan(
    fixture: &Fixture,
    context: Option<VectorReadContext>,
    collapse: bool,
    filter: &str,
) -> Result<(Option<VectorReadReceipt>, Vec<(u64, u32)>), Status> {
    let mut client = fixture.client.clone();
    let mut stream = client
        .stream_search(tokio_stream::iter([StreamSearchRequest {
            payload: Some(stream_search_request::Payload::Start(StartStreamSearch {
                vector_field: fixture.field.clone(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector: fixture.vector.clone(),
                collapse_parents: collapse,
                read_context: context.clone(),
                filter: pipestream_search::cel::compile_filter(filter).unwrap(),
                ..Default::default()
            })),
        }]))
        .await?
        .into_inner();
    let mut receipt = None;
    let mut hits = Vec::new();
    while let Some(frame) = match stream.message().await {
        Ok(frame) => frame,
        Err(error) => {
            assert!(receipt.is_none(), "refusal after scan output");
            return Err(error);
        }
    } {
        match frame.payload.unwrap() {
            stream_search_response::Payload::ReadReady(ready) => {
                assert!(context.is_some() && receipt.is_none());
                receipt = Some(ready);
            }
            stream_search_response::Payload::Batch(batch) => {
                assert_eq!(
                    receipt.is_some(),
                    context.is_some(),
                    "candidate before receipt"
                );
                let stride = if collapse { 20 } else { 12 };
                assert_eq!(batch.hits.len() % stride, 0);
                for hit in batch.hits.chunks_exact(stride) {
                    hits.push((
                        u64::from_le_bytes(hit[..8].try_into().unwrap()),
                        u32::from_le_bytes(hit[8..12].try_into().unwrap()),
                    ));
                    if collapse {
                        assert_eq!(u64::from_le_bytes(hit[12..].try_into().unwrap()), 42);
                    }
                }
            }
            stream_search_response::Payload::Summary(summary) => {
                assert_eq!(
                    receipt.is_some(),
                    context.is_some(),
                    "completion before receipt"
                );
                assert!(summary.certified());
                assert!(stream.message().await?.is_none());
                return Ok((receipt, hits));
            }
            other => panic!("unexpected frame {other:?}"),
        }
    }
    panic!("scan ended without completion")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_scan_path_certifies_its_view_before_emitting_and_filters_before_scoring() {
    for coalesce in [false, true] {
        let fixture = fixture(coalesce).await;
        let (_, reference) = shard_scan(&fixture, None, false, "").await.unwrap();
        assert_eq!(reference.len(), 3); // includes private and vector-only rows
        let score = reference
            .iter()
            .find(|hit| hit.vector_id == 100)
            .unwrap()
            .score
            .to_bits();
        for collapse in [false, true] {
            for filter in [
                "",
                "audience == 'public' || audience == 'private'",
                "audience == 'private'",
            ] {
                let (receipt, hits) =
                    shard_scan(&fixture, Some(fixture.context.clone()), collapse, filter)
                        .await
                        .unwrap();
                check_receipt(&receipt.unwrap(), &fixture);
                let actual: Vec<_> = hits
                    .iter()
                    .map(|hit| (hit.vector_id, hit.score.to_bits()))
                    .collect();
                let expected = if filter == "audience == 'private'" {
                    vec![]
                } else {
                    vec![(100, score)]
                };
                assert_eq!(actual, expected);
                let (receipt, hits) =
                    streaming_scan(&fixture, Some(fixture.context.clone()), collapse, filter)
                        .await
                        .unwrap();
                check_receipt(&receipt.unwrap(), &fixture);
                assert_eq!(hits, expected);
            }
        }
        // A missing-value authority predicate must not admit vector-only row 103.
        let mut missing = fixture.context.clone();
        missing.visibility.as_mut().unwrap().filter =
            pipestream_search::cel::compile_filter("!has(audience)").unwrap();
        let (_, hits) = shard_scan(&fixture, Some(missing.clone()), false, "")
            .await
            .unwrap();
        assert!(hits.is_empty());
        let (_, hits) = streaming_scan(&fixture, Some(missing), false, "")
            .await
            .unwrap();
        assert!(hits.is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_or_stale_scan_contexts_refuse_before_any_receipt_or_hit() {
    for coalesce in [false, true] {
        let mut fixture = fixture(coalesce).await;
        for case in 0..4 {
            let mut context = fixture.context.clone();
            fixture.field = if case == 0 { "signal" } else { "semantic" }.into();
            match case {
                0 => {}
                1 => context.expected_stats_epoch += 1,
                2 => context.expected_stats_incarnation = vec![9; 32],
                _ => context.visibility = Some(DocumentVisibility::default()),
            }
            let expected = if case == 3 {
                Code::InvalidArgument
            } else {
                Code::FailedPrecondition
            };
            for collapse in [false, true] {
                assert_eq!(
                    shard_scan(&fixture, Some(context.clone()), collapse, "")
                        .await
                        .unwrap_err()
                        .code(),
                    expected
                );
                assert_eq!(
                    streaming_scan(&fixture, Some(context.clone()), collapse, "")
                        .await
                        .unwrap_err()
                        .code(),
                    expected
                );
            }
        }
        fixture
            .client
            .delete_documents(DeleteDocumentsRequest {
                doc_ids: vec![100],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            shard_scan(&fixture, Some(fixture.context.clone()), false, "")
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
        assert_eq!(
            streaming_scan(&fixture, Some(fixture.context.clone()), false, "")
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_identity_resolution_cannot_escape_the_scans_authority_view() {
    let fixture = fixture(false).await;
    let mut client = fixture.client.clone();
    let (tx, rx) = mpsc::channel(4);
    tx.send(StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(StartStreamSearch {
            vector_field: fixture.field.clone(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: fixture.vector.clone(),
            read_context: Some(fixture.context.clone()),
            identity_limits: Some(StreamIdentityLimits {
                max_rows: 10,
                max_response_bytes: 4096,
                timeout_ms: 5000,
            }),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let mut stream = client
        .stream_search(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    let stream_search_response::Payload::ReadReady(receipt) =
        stream.message().await.unwrap().unwrap().payload.unwrap()
    else {
        panic!("receipt must be first")
    };
    check_receipt(&receipt, &fixture);
    loop {
        match stream.message().await.unwrap().unwrap().payload.unwrap() {
            stream_search_response::Payload::Batch(_) => {}
            stream_search_response::Payload::IdentityReady(_) => break,
            other => panic!("unexpected {other:?}"),
        }
    }
    tx.send(StreamSearchRequest {
        payload: Some(stream_search_request::Payload::ResolveIdentities(
            ResolveStreamIdentities {
                vector_ids: vec![101],
            },
        )),
    })
    .await
    .unwrap();
    assert_eq!(
        stream.message().await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relay_refuses_a_scoped_scan_before_dialing_any_children() {
    let (address, _, task) = pipestream_search::harness::start_relay(vec![
        "http://must-not-resolve.invalid:50051".into(),
    ])
    .await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    let response = client
        .stream_search(tokio_stream::iter([StreamSearchRequest {
            payload: Some(stream_search_request::Payload::Start(StartStreamSearch {
                vector_field: "semantic".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                read_context: Some(VectorReadContext::default()),
                ..Default::default()
            })),
        }]))
        .await;
    assert_eq!(response.unwrap_err().code(), Code::FailedPrecondition);
    task.abort();
    let _ = task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_read_routes_preserve_scoped_receipts_through_two_levels() {
    let mut fixture = fixture(false).await;
    let (first, _, first_task) =
        pipestream_search::harness::start_relay(vec![fixture.address.clone()]).await;
    let (second, _, second_task) =
        pipestream_search::harness::start_relay(vec![first.clone()]).await;
    let visibility = fixture.context.visibility.clone();
    let scope = VisibilityScope::new(visibility.as_ref()).unwrap();
    let mut last_claim = None;
    for address in [fixture.address.clone(), first, second.clone()] {
        let mut client = NodeServiceClient::connect(address).await.unwrap();
        let stats = client
            .term_stats(TermStatsRequest {
                version_only: true,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let native = client
            .vector_rescore(VectorRescoreRequest {
                vector: fixture.vector.clone(),
                candidate_ids: vec![100, 101, 102, 103],
                field: "semantic".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                visibility: visibility.clone(),
                expected_stats_epoch: stats.stats_epoch,
                expected_stats_incarnation: stats.stats_incarnation.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            native.hits.iter().map(|hit| hit.doc_id).collect::<Vec<_>>(),
            [100]
        );
        assert_eq!(native.vector_binding.as_ref(), Some(&fixture.binding));
        assert_eq!(native.stats_epoch, stats.stats_epoch);
        assert_eq!(native.stats_incarnation, stats.stats_incarnation);
        scope
            .validate_echo(
                &native.visibility_fingerprint,
                &native.visibility_columns_known,
            )
            .unwrap();
        let exact = client
            .exact_vector_rescore(ExactVectorRescoreRequest {
                vector: fixture.vector.clone(),
                candidate_ids: vec![100, 101, 102, 103],
                field: "semantic".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                visibility: visibility.clone(),
                expected_stats_epoch: stats.stats_epoch,
                expected_stats_incarnation: stats.stats_incarnation.clone(),
                max_logical_bytes: 64,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            exact.hits.iter().map(|hit| hit.doc_id).collect::<Vec<_>>(),
            [100]
        );
        assert_eq!(exact.logical_bytes, 64);
        assert_eq!(exact.vector_binding.as_ref(), Some(&fixture.binding));
        assert_eq!(exact.stats_epoch, stats.stats_epoch);
        scope
            .validate_echo(
                &exact.visibility_fingerprint,
                &exact.visibility_columns_known,
            )
            .unwrap();
        let dense = client
            .resolve_vector_bitmap(VectorBitmapRequest {
                field: "semantic".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                visibility: visibility.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(dense.base_label, 100);
        assert_eq!(dense.bits, [1]);
        assert_eq!(dense.vector_binding.as_ref(), Some(&fixture.binding));
        assert_eq!(dense.stats_epoch, stats.stats_epoch);
        scope
            .validate_echo(
                &dense.visibility_fingerprint,
                &dense.visibility_columns_known,
            )
            .unwrap();
        let lexical = client
            .resolve_lexical_bitmap(LexicalBitmapRequest {
                terms: vec!["word".into()],
                visibility: visibility.clone(),
                analysis_fingerprint: pipestream_search::analyzer::analysis_fingerprint(Some(
                    &body_spec(),
                )),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(lexical.bits, [1]);
        assert_eq!(lexical.stats_epoch, stats.stats_epoch);
        scope
            .validate_echo(
                &lexical.visibility_fingerprint,
                &lexical.visibility_columns_known,
            )
            .unwrap();
        let filtered = client
            .resolve_filter_bitmap(FilterBitmapRequest {
                visibility: visibility.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(filtered.bits, [1]);
        assert_eq!(filtered.stats_epoch, stats.stats_epoch);
        scope
            .validate_echo(
                &filtered.visibility_fingerprint,
                &filtered.visibility_columns_known,
            )
            .unwrap();
        let prefix = client
            .expand_term_prefix(ExpandTermPrefixRequest {
                field: "body".into(),
                prefix: "wo".into(),
                cap: 10,
                visibility: visibility.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(prefix.terms, ["word"]);
        scope
            .validate_echo(
                &prefix.visibility_fingerprint,
                &prefix.visibility_columns_known,
            )
            .unwrap();
        let suggest = client
            .suggest_terms(SuggestTermsRequest {
                field: "body".into(),
                prefix: "wo".into(),
                visibility: visibility.clone(),
                max_scan: 100,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(suggest.entries.len(), 1);
        assert_eq!(suggest.entries[0].df, 1);
        scope
            .validate_echo(
                &suggest.visibility_fingerprint,
                &suggest.visibility_columns_known,
            )
            .unwrap();
        let boolean = client
            .evaluate_boolean(BooleanShardRequest {
                root: Some(BooleanPlanGroup {
                    must: vec![BooleanPlanNode {
                        node: Some(boolean_plan_node::Node::Leaf(0)),
                    }],
                    ..Default::default()
                }),
                leaves: vec![BooleanPlanLeaf {
                    leaf: Some(boolean_plan_leaf::Leaf::Dense(BooleanPlanDense {
                        field: "semantic".into(),
                        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                        vector: fixture.vector.clone(),
                        exact_fp32: false,
                    })),
                }],
                depth: 4,
                visibility: visibility.clone(),
                expected_stats_epoch: stats.stats_epoch,
                expected_stats_incarnation: stats.stats_incarnation.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            boolean
                .candidates
                .iter()
                .map(|candidate| candidate.doc_id)
                .collect::<Vec<_>>(),
            [100]
        );
        let receipt = boolean.read_receipt.unwrap();
        assert_eq!(receipt.stats_epoch, stats.stats_epoch);
        assert_eq!(receipt.stats_incarnation, stats.stats_incarnation);
        assert_eq!(receipt.vector_binding.as_ref(), Some(&fixture.binding));
        scope
            .validate_echo(
                &receipt.visibility_fingerprint,
                &receipt.visibility_columns_known,
            )
            .unwrap();
        let refused = client
            .vector_rescore(VectorRescoreRequest {
                field: "wrong".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector: fixture.vector.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::FailedPrecondition);
        last_claim = Some(stats);
    }
    fixture
        .client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![100],
            ..Default::default()
        })
        .await
        .unwrap();
    let stats = last_claim.unwrap();
    let refused = NodeServiceClient::connect(second)
        .await
        .unwrap()
        .vector_rescore(VectorRescoreRequest {
            field: "semantic".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: fixture.vector.clone(),
            visibility,
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    first_task.abort();
    second_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_dense_selection_requires_the_declared_field_and_refuses_an_alias() {
    let fixture = fixture(false).await;
    for streaming in [false, true] {
        let coordinator = CoordinatorServiceImpl::new(vec![fixture.address.clone()])
            .with_stream_search(streaming)
            .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default());
        let request = SearchRequest {
            field: "semantic".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: fixture.vector.clone(),
            k: 4,
            ..Default::default()
        };
        let named = coordinator
            .search(tonic::Request::new(request.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(named.hits.len(), 3);
        for (field, code) in [
            ("", Code::InvalidArgument),
            ("signal", Code::FailedPrecondition),
        ] {
            let refused = coordinator
                .search(tonic::Request::new(SearchRequest {
                    field: field.into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                    ..request.clone()
                }))
                .await
                .unwrap_err();
            assert_eq!(refused.code(), code);
        }
        for field in ["", "semantic", "signal"] {
            let sel = common::dense_field_selection(
                "dense",
                field,
                fixture.vector.clone(),
                DenseExecutionMode::Exhaustive as i32,
                0,
            );
            let query = QueryRequest {
                k: 4,
                selection_k: 4,
                selection: Some(sel),
                ..Default::default()
            };
            let response = coordinator.query(tonic::Request::new(query)).await;
            match field {
                "" => assert_eq!(response.unwrap_err().code(), Code::InvalidArgument),
                "signal" => assert_eq!(response.unwrap_err().code(), Code::FailedPrecondition),
                _ => assert_eq!(response.unwrap().into_inner().hits.len(), named.hits.len()),
            }
        }
    }
}
