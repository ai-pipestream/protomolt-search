//! Online reshard tail catch-up with live cutover and offline WAL binding replay.

use super::*;

pub(crate) fn routed_mapped_range(start: usize, end: usize) -> Vec<IngestMappedRequest> {
    std::iter::once(IngestMappedRequest {
        payload: Some(ingest_mapped_request::Payload::Bind(bind())),
    })
    .chain((start..end).map(|i| IngestMappedRequest {
        payload: Some(ingest_mapped_request::Payload::RoutedDocument(
            RoutedMappedDocument {
                stable_key: format!("law.v1.Case/case-{i}").into_bytes(),
                document: doc(i).encode(),
            },
        )),
    }))
    .collect()
}

pub(crate) type NodeTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

pub(crate) async fn spawn_live_reshard_children(
    children_images: &[ChildImage],
    analysis: &str,
) -> (Vec<LiveChild>, Vec<NodeTask>) {
    let (mut children, mut handles) = (Vec::new(), Vec::new());
    for c in children_images {
        let cfg = NodeConfig {
            index_path: Some(c.vector_path.clone()),
            slot_offset: c.slot_offset,
            wal: true,
            ..case_node_config(analysis.to_string())
        };
        let svc = pipestream_search::node::NodeServiceImpl::open(cfg, None).unwrap();
        let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", lis.local_addr().unwrap());
        let incoming = pipestream_search::harness::nodelay_incoming(lis);
        let srv = svc.into_server(pipestream_search::MAX_MESSAGE_BYTES);
        handles.push(tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(srv)
                .serve_with_incoming(incoming),
        ));
        children.push(LiveChild {
            addr,
            replica: None,
            hash_lo: c.hash_lo,
            hash_hi: c.hash_hi,
            slot_offset: c.slot_offset,
            base_vectors: 0,
            base_document_slots: 0,
            applied_vectors: 0,
            applied_documents: 0,
        });
    }
    (children, handles)
}

/// One hash-ranged entry of a coordinator shard map.
pub(crate) fn map_shard(addr: &str, slot_offset: u64, range: (u64, u64)) -> ShardMapShard {
    ShardMapShard {
        addr: addr.to_string(),
        replica: None,
        slot_offset: Some(slot_offset),
        slot_limit: None,
        hash_lo: Some(range.0),
        hash_hi: Some(range.1),
        placement: None,
    }
}

/// Write the coordinator's live shard map file.
pub(crate) fn write_live_map(path: &std::path::Path, map: &ShardMap) {
    std::fs::write(path, toml::to_string(map).unwrap()).unwrap();
}

/// The reshard analyzer over the mock analysis service.
pub(crate) fn mock_analyzer(analysis: &str) -> Box<pipestream_search::reshard::Analyzer<'static>> {
    let rt = tokio::runtime::Handle::current();
    let addr = analysis.to_string();
    Box::new(move |docs| {
        tokio::task::block_in_place(|| {
            rt.block_on(pipestream_search::analyzer::analyze_batch_streams(
                &addr, docs, 1,
            ))
            .map_err(|e| e.to_string())
        })
    })
}

/// Split the shard at `source_path` in two, the children's ids above its own.
pub(crate) fn split_mapped_baseline(
    source_path: &std::path::Path,
    out_dir: &std::path::Path,
    analysis: &str,
) -> StableReshardOutput {
    let g = resolve_gen(&pipestream_search::wal::wal_dir(source_path)).unwrap();
    let source_first_id = pipestream_search::wal::read_manifest(&g)
        .unwrap()
        .slot_offset;
    let mut analyze = mock_analyzer(analysis);
    let fields = ["body".to_string(), "meta_author".to_string()];
    let req = SplitRequest::new(std::slice::from_ref(&g), 2, out_dir)
        .slot_base(source_first_id + 10_000)
        .slot_stride(10_000)
        .bm25_fields(Some(&fields));
    split_stable_logs_with(&req, analyze.as_mut()).unwrap()
}

/// Serve a coordinator on a fresh listener.
pub(crate) async fn serve_coordinator(coordinator: CoordinatorServiceImpl) -> (String, NodeTask) {
    let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", lis.local_addr().unwrap());
    let srv =
        CoordinatorServiceImpl::into_server(coordinator, pipestream_search::MAX_MESSAGE_BYTES);
    let incoming = pipestream_search::harness::nodelay_incoming(lis);
    let handle = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(srv)
            .serve_with_incoming(incoming),
    );
    (addr, handle)
}

async fn verify_live_cutover_and_routed_bind(
    root: &std::path::Path,
    source: &str,
    analysis: String,
    source_client: &mut NodeServiceClient<tonic::transport::Channel>,
    state: &LiveReshardState,
) -> NodeTask {
    let coord = CoordinatorServiceImpl::new(vec![source.to_string()])
        .with_topology_generation(1)
        .with_bm25(Some(analysis), Default::default())
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let (coord_addr, coord_handle) = serve_coordinator(coord).await;
    source_client
        .ingest_mapped(tokio_stream::iter(routed_mapped_range(5, 6)))
        .await
        .unwrap();
    let (state_path, map_path) = (root.join("live-state.toml"), root.join("shard-map.toml"));
    let live_map = ShardMap {
        generation: 1,
        shards: vec![map_shard(source, 0, (0, u64::MAX))],
        placement: None,
        derived: Vec::new(),
    };
    write_live_map(&map_path, &live_map);
    let final_st = atomic_live_cutover(&coord_addr, state, &state_path, &map_path)
        .await
        .unwrap();
    assert!(final_st.source_clock > state.source_clock);
    assert_eq!(load_shard_map(&map_path).unwrap().generation, 2);
    let rows: u64 = final_st
        .children
        .iter()
        .map(|c| c.base_vectors + c.applied_vectors)
        .sum();
    assert_eq!(rows, 6);
    let mut client = SearchServiceClient::connect(coord_addr).await.unwrap();
    let bind_msg = RoutedMappedBind {
        collection: String::new(),
        required_topology_generation: 2,
        bind: Some(bind()),
    };
    let req = RoutedIngestMappedRequest {
        payload: Some(routed_ingest_mapped_request::Payload::Bind(bind_msg)),
    };
    let resp = client
        .routed_ingest_mapped(tokio_stream::iter([req]))
        .await
        .unwrap();
    assert_eq!(resp.into_inner().served_topology_generation, 2);
    coord_handle
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_reshard_catches_the_tail_and_cuts_over_without_stopping_queries() {
    let (analysis, _mock) = start_mock_analysis().await;
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("tvmapped_live_reshard_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let source_path = root.join("source.tv");
    let (source, source_handle) = start_empty_node(NodeConfig {
        index_path: Some(source_path.clone()),
        wal: true,
        wal_buckets: 8,
        ..case_node_config(analysis.clone())
    })
    .await;
    seed_calibration(&source).await;
    let mut source_client = NodeServiceClient::connect(source.clone()).await.unwrap();
    source_client
        .ingest_mapped(tokio_stream::iter(routed_mapped_range(0, 4)))
        .await
        .unwrap();
    source_client.flush(FlushRequest {}).await.unwrap();

    let baseline = split_mapped_baseline(&source_path, &root.join("children"), &analysis);
    assert_eq!(baseline.source_cutoffs.len(), 1);
    let (children, child_handles) =
        spawn_live_reshard_children(&baseline.images.children, &analysis).await;
    let live_source = LiveSource {
        addr: source.clone(),
        hash_lo: 0,
        hash_hi: u64::MAX,
        cutoff: baseline.source_cutoffs[0].clone(),
    };
    let state = initialize_live_reshard(live_source, 1, 2, children)
        .await
        .unwrap();
    source_client
        .ingest_mapped(tokio_stream::iter(routed_mapped_range(4, 5)))
        .await
        .unwrap();
    let state = catch_up_children_once(&state).await.unwrap();
    assert!(state.source_clock > baseline.source_cutoffs[0].high_watermark);

    let coord_handle =
        verify_live_cutover_and_routed_bind(&root, &source, analysis, &mut source_client, &state)
            .await;
    for h in [coord_handle, source_handle]
        .into_iter()
        .chain(child_handles)
    {
        h.abort();
    }
    std::fs::remove_dir_all(root).ok();
}

/// Replay must not launder a binding away: the bind rides the WAL
/// (markers), and resharded children come out bound to the same plan
/// their parent was written under.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reshard_replay_carries_the_complete_binding() {
    let (analysis, _mock) = start_mock_analysis().await;
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("tvmapped_reshard_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let index_path = dir.join("shard.tv");

    let (addr, _node) = start_empty_node(NodeConfig {
        index_path: Some(index_path.clone()),
        wal: true,
        wal_buckets: 8,
        ..case_node_config(analysis.clone())
    })
    .await;
    seed_calibration(&addr).await;
    send(&addr, bind(), (0..4).map(|i| doc(i).encode()).collect())
        .await
        .expect("mapped ingest succeeds");
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    client
        .flush(pipestream_search::pb::FlushRequest {})
        .await
        .unwrap();

    let handle = tokio::runtime::Handle::current();
    let analysis_addr = analysis.clone();
    let mut analyze = move |docs: &[(
        &str,
        Option<&pipestream_search::pb::AnalysisSpec>,
        pipestream_search::analyzer::SessionLayers,
    )]| {
        tokio::task::block_in_place(|| {
            handle.block_on(async {
                let mut out = Vec::with_capacity(docs.len());
                for (text, spec, layers) in docs {
                    let analyzed = if *layers != Default::default() {
                        pipestream_search::analyzer::analyze_batch(
                            &analysis_addr,
                            &[(*text, *spec, *layers)],
                        )
                        .await
                        .map(|mut batch| batch.remove(0))
                    } else {
                        pipestream_search::analyzer::analyze_document(&analysis_addr, text, *spec)
                            .await
                    };
                    out.push(analyzed.map_err(|e| e.to_string())?);
                }
                Ok(out)
            })
        })
    };
    let fields: Vec<String> = vec!["body".into(), "meta_author".into()];
    let gen =
        pipestream_search::reshard::resolve_gen(&pipestream_search::wal::wal_dir(&index_path))
            .unwrap();
    let source_binding = pipestream_search::reshard::read_generation_binding(&gen)
        .unwrap()
        .unwrap();
    assert_eq!(source_binding, expected_binding());
    let out_dir = dir.join("out");
    let output = pipestream_search::reshard::merge(
        &[gen],
        &out_dir,
        None,
        false,
        Some(&fields),
        &mut analyze,
    )
    .unwrap();
    assert_eq!(output.children.len(), 1);
    let child_bm25 = common::catalog::segment_bm25(&output.children[0].vector_path, 0);
    let child = pipestream_search::postings::Bm25Store::load(&child_bm25).unwrap();
    assert_eq!(child.doc_count(), 4);
    assert_eq!(child.binding(), Some(&source_binding));
    for row in 0..4 {
        let original = (0..4)
            .find(|i| child.text(row) == doc(*i).title.as_deref())
            .unwrap();
        assert_eq!(
            child.protobuf_source(row).unwrap(),
            Some((
                ProtobufSource {
                    descriptor_set: case_set(),
                    message_type: "law.v1.Case".into(),
                    payload: doc(original).encode(),
                },
                None
            ))
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}
