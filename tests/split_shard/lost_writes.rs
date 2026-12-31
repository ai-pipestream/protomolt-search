//! A write to the shard that a split takes out of service is refused or is
//! in a child. It is never acknowledged into a shard that no route names.

use super::*;
use pipestream_search::node_agent::restore_fences;

struct Splitting {
    dir: dir::TestDir,
    node: NodeServiceImpl,
    addr: String,
    handle: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    control: String,
    agent: NodeAgent,
}

/// A node whose shard s0 the plane has asked it to split.
async fn splitting(tag: &str) -> Splitting {
    let dir = tempdir(tag);
    let node_a = NodeServiceImpl::open(shard_config(dir.join("a/shard")), None).unwrap();
    let (addr_a, _handle_a) = serve_node(node_a.clone()).await;
    let corpus = unit_vectors(2_000, DIM, 0xCA11_0001);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &corpus);
    client(&addr_a)
        .await
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, BIT_WIDTH, &shift, &scale,
        ))
        .await
        .unwrap();
    for i in 0..DOCS {
        ingest_keyed(&addr_a, i).await.unwrap();
    }
    client(&addr_a).await.flush(FlushRequest {}).await.unwrap();

    let coordinator = CoordinatorServiceImpl::new(vec![addr_a.clone()])
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(1)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let plane = DurableControlPlane::open(
        dir.join("control.json"),
        ControlPolicy {
            lease_ms: 60_000,
            replication_factor: 1,
            // Above the source's 40 rows' worth of half: the source splits,
            // its children (about 22 rows each) do not qualify again.
            split_rows: 35,
            merge_rows: 0,
            compact_segments: u32::MAX,
            compact_tombstone_ppm: 1_000_000,
            history_limit: 8,
        },
    )
    .unwrap();
    plane
        .bootstrap_topology(1, &coordinator.current_topology_routes())
        .unwrap();
    let control_addr =
        serve_control(ClusterControlService::new(plane).with_coordinator(coordinator.clone()))
            .await;
    let agent = NodeAgent::new(
        agent_config(&dir, &control_addr, &addr_a),
        vec![ServedShard::configured(
            "s0",
            node_a.clone(),
            addr_a.clone(),
            Some((0, u64::MAX)),
        )],
    );
    agent.register().await.unwrap();
    assert_eq!(agent.report_all().await.unwrap(), 1);
    let plan = reconcile(&control_addr).await;
    let split = plan
        .actions
        .iter()
        .find(|a| a.kind == PlacementActionKind::SplitShard as i32)
        .cloned()
        .expect("the plane plans a split of the over-full primary");
    assert_eq!(
        (split.shard_id.as_str(), split.target_node_id.as_str()),
        ("s0", "a")
    );
    assert_eq!((split.hash_lo, split.hash_hi), (0, u64::MAX));

    Splitting {
        dir,
        node: node_a,
        addr: addr_a,
        handle: _handle_a,
        control: control_addr,
        agent,
    }
}

fn agent_over(
    dir: &std::path::Path,
    control: &str,
    addr: &str,
    node: NodeServiceImpl,
) -> NodeAgent {
    let shard = ServedShard::configured("s0", node, addr.to_string(), Some((0, u64::MAX)));
    NodeAgent::new(agent_config(dir, control, addr), vec![shard])
}

/// Serve `node` where the process before it listened.
async fn serve_again(addr: &str, node: NodeServiceImpl) {
    let at = addr.trim_start_matches("http://");
    let listener = loop {
        match TcpListener::bind(at).await {
            Ok(listener) => break listener,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    let service = NodeServiceImpl::into_server(node, pipestream_search::MAX_MESSAGE_BYTES);
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener)),
    );
}

/// The node's next start, as the serving binary does it: the shard opened,
/// fenced if a split says so, and the agent over it.
async fn restarted(before: Splitting) -> (dir::TestDir, NodeServiceImpl, NodeAgent, String) {
    let Splitting {
        dir,
        node,
        addr,
        handle,
        control,
        agent,
    } = before;
    agent.stop();
    drop(agent);
    handle.abort();
    drop(node);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let node = NodeServiceImpl::open(shard_config(dir.join("a/shard")), None).unwrap();
    restore_fences(&dir.join("a-data"), "", "s0", &node);
    serve_again(&addr, node.clone()).await;
    let agent = agent_over(&dir, &control, &addr, node.clone());
    agent.register().await.unwrap();
    // The children come back at their recorded ports, once the listeners of
    // the process before have closed.
    let limit = tokio::time::Instant::now() + Duration::from_secs(30);
    while let Err(error) = agent.open_placed().await {
        assert!(error.contains("Address already in use"), "{error}");
        assert!(tokio::time::Instant::now() < limit, "{error}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (dir, node, agent, addr)
}

async fn refused(addr: &str) {
    let refusal = ingest_keyed(addr, 5_000).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
    assert!(refusal.message().contains("s0-0"), "{refusal}");
}

/// A client can hold an ingest stream open while nothing arrives. One that
/// opened before the split has its next row after the fence. The row is
/// refused, or it is acknowledged and then found in a child once the split
/// completes: never acknowledged into the source alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_open_across_the_split_is_refused_or_reaches_a_child() {
    let split = splitting("open-stream").await;
    let (rows, stream) = tokio::sync::mpsc::channel::<AddDocumentsRequest>(1);
    let mut writer = client(&split.addr).await;
    let mut request = Request::new(tokio_stream::wrappers::ReceiverStream::new(stream));
    request.metadata_mut().insert_bin(
        pipestream_search::replication::STABLE_KEYS_METADATA,
        stable_metadata(b"case-late"),
    );
    let call = tokio::spawn(async move { writer.add_documents(request).await });
    let mut health = client(&split.addr).await;
    while !health
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner()
        .ingest_active
    {
        tokio::task::yield_now().await;
    }
    // The split fences the source; with the stream open it may wait.
    let mut pass = split.agent.run_once().await;
    let row = AddDocumentsRequest {
        text: format!("{} latearrival", doc_text(0)),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    rows.send(row).await.unwrap();
    drop(rows);
    let answer = call.await.unwrap();
    if let Ok(added) = &answer {
        // The split waits for the vector of the row.
        let vector = AddVectorsRequest::vectors_only(
            unit_vectors(1, DIM, 1),
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        );
        let vector = vector.beside(added.get_ref().first_row.clone());
        let mut request = Request::new(tokio_stream::iter([vector]));
        request.metadata_mut().insert_bin(
            pipestream_search::replication::STABLE_KEYS_METADATA,
            stable_metadata(b"case-late"),
        );
        client(&split.addr)
            .await
            .add_vectors(request)
            .await
            .unwrap();
    }
    let limit = tokio::time::Instant::now() + Duration::from_secs(30);
    while split.agent.shard_ids() != ["s0-0", "s0-1"] {
        assert!(
            tokio::time::Instant::now() < limit,
            "split did not end: {pass:?}"
        );
        pass = split.agent.run_once().await;
    }
    let children: u64 = children_docs(&split.control).await;
    match answer {
        Err(refusal) => {
            assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
            assert_eq!(children, DOCS as u64, "a refused row reached a child");
        }
        Ok(_) => assert_eq!(
            children,
            DOCS as u64 + 1,
            "an acknowledged row is in no child (split pass: {pass:?})"
        ),
    }
}

/// The vector of a row whose document is already in: its stream is open
/// when the split closes the source. The vector is turned down, or it is
/// acknowledged and, once the split completes, it is in the child whose
/// range covers the row's key, beside the document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_stream_open_across_the_split_is_refused_or_reaches_its_child() {
    let split = splitting("open-vector-stream").await;
    let key = format!("case-{DOCS}");
    let row = add_document_keyed(&split.addr, DOCS).await.unwrap();
    let (rows, stream) = tokio::sync::mpsc::channel::<AddVectorsRequest>(1);
    let mut writer = client(&split.addr).await;
    let mut request = Request::new(tokio_stream::wrappers::ReceiverStream::new(stream));
    request.metadata_mut().insert_bin(
        pipestream_search::replication::STABLE_KEYS_METADATA,
        stable_metadata(key.as_bytes()),
    );
    let call = tokio::spawn(async move { writer.add_vectors(request).await });
    let mut health = client(&split.addr).await;
    while !health
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner()
        .ingest_active
    {
        tokio::task::yield_now().await;
    }
    let mut pass = split.agent.run_once().await;
    let corpus = unit_vectors(DOCS + 1, DIM, 0x5EED_CA11);
    let vector = corpus[DOCS * DIM..].to_vec();
    let vectors =
        AddVectorsRequest::vectors_only(vector, DIM as u32, pipestream_search::harness::TEST_MODEL);
    rows.send(vectors.beside(row)).await.unwrap();
    drop(rows);
    let answer = call.await.unwrap();
    let limit = tokio::time::Instant::now() + Duration::from_secs(30);
    while split.agent.shard_ids() != ["s0-0", "s0-1"] {
        assert!(
            tokio::time::Instant::now() < limit,
            "split did not end: {pass:?}"
        );
        pass = split.agent.run_once().await;
    }
    let at = pipestream_search::coordinator::stable_routing_hash(key.as_bytes());
    let plan = reconcile(&split.control).await;
    let mut vectors = 0;
    let mut owner = None;
    for replica in plan
        .replicas
        .iter()
        .filter(|r| r.shard_id.starts_with("s0-"))
    {
        let child = client(&replica.addr)
            .await
            .health(HealthRequest {})
            .await
            .unwrap()
            .into_inner();
        vectors += child.num_vectors;
        if (replica.hash_lo..=replica.hash_hi).contains(&at) {
            owner = Some((replica.addr.clone(), child));
        }
    }
    let (owner_addr, owner) = owner.expect("a child covers the row's key");
    // A document sealed without its vector takes a provider row, so the
    // vector count alone does not tell whether the vector is there; a
    // search for it does.
    let best = best_score(&owner_addr, &corpus[DOCS * DIM..]).await;
    match answer {
        Err(refusal) => {
            assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
            assert!(
                best < 0.9,
                "a refused vector is in {owner_addr} ({best}): {refusal}"
            );
        }
        Ok(_) => {
            assert!(
                best >= 0.9,
                "an acknowledged vector is not in {owner_addr} ({best}, split pass: {pass:?})"
            );
            assert_eq!(vectors, DOCS as u64 + 1, "{owner:?}");
        }
    }
}

/// The best score of a search for `vector` on the shard at `addr`.
async fn best_score(addr: &str, vector: &[f32]) -> f32 {
    let coordinator = CoordinatorServiceImpl::new(vec![addr.to_string()]);
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 1,
        vector: vector.to_vec(),
        ..Default::default()
    };
    let response = SearchService::search(&coordinator, Request::new(request))
        .await
        .unwrap()
        .into_inner();
    response.hits[0].score
}

/// Live documents across the children the plane now names.
async fn children_docs(control: &str) -> u64 {
    let plan = reconcile(control).await;
    let mut total = 0;
    for replica in plan
        .replicas
        .iter()
        .filter(|r| r.shard_id.starts_with("s0-"))
    {
        let health = client(&replica.addr)
            .await
            .health(HealthRequest {})
            .await
            .unwrap()
            .into_inner();
        total += health.live_docs;
    }
    total
}

/// The node dies after the plane took the split and before the source's
/// marker is on disk; a file in the place of the marker's directory stands
/// for that. The next start refuses writes, and its first report retires the
/// source instead of registering it over its children.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_dies_before_the_marker_retires_the_source_at_its_next_start() {
    let split = splitting("no-marker").await;
    let retired = split.dir.join("a-data/unnamed/retired");
    let in_the_way = retired.clone();
    split.agent.set_before_complete(Some(Arc::new(move || {
        let path = in_the_way.clone();
        Box::pin(async move { std::fs::write(path, "").unwrap() })
    })));
    split.agent.run_once().await.unwrap_err();
    std::fs::remove_file(&retired).unwrap();
    let control = split.control.clone();
    let (_dir, _node, agent, addr) = restarted(split).await;
    refused(&addr).await;
    assert_eq!(agent.report_all().await.unwrap(), 2, "the children alone");
    refused(&addr).await;
    let plan = reconcile(&control).await;
    let mut served: Vec<_> = plan.replicas.iter().map(|r| r.shard_id.as_str()).collect();
    served.sort_unstable();
    assert_eq!(served, ["s0-0", "s0-1"]);
}

/// The node dies with the source fenced and the plane not told yet. The next
/// start refuses writes, and the split goes on to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_dies_with_the_source_fenced_goes_on_with_the_split() {
    let split = splitting("fenced").await;
    let reached = Arc::new(tokio::sync::Notify::new());
    let at = Arc::clone(&reached);
    split.agent.set_before_complete(Some(Arc::new(move || {
        let at = Arc::clone(&at);
        Box::pin(async move {
            at.notify_one();
            std::future::pending::<()>().await
        })
    })));
    let agent = split.agent.clone();
    let pass = tokio::spawn(async move { agent.run_once().await });
    reached.notified().await;
    pass.abort();
    let _ = pass.await;
    split.agent.set_before_complete(None);
    let (_dir, _node, agent, addr) = restarted(split).await;
    refused(&addr).await;
    assert!(agent.shard_ids().contains(&"s0".to_string()));
    agent.run_once().await.unwrap();
    assert_eq!(agent.shard_ids(), ["s0-0", "s0-1"]);
    refused(&addr).await;
}

/// The report loop runs beside the split. A report that comes while the split
/// completes does not bring the source back into the plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_report_while_a_split_completes_does_not_bring_the_source_back() {
    let split = splitting("report").await;
    let (sent, mut report) = tokio::sync::mpsc::unbounded_channel();
    let agent = split.agent.clone();
    split.agent.set_before_complete(Some(Arc::new(move || {
        let (agent, sent) = (agent.clone(), sent.clone());
        Box::pin(async move {
            tokio::spawn(async move { sent.send(agent.report_all().await) });
            // Time for a report that does not wait to end; a slow machine
            // only makes the check weaker.
            tokio::time::sleep(Duration::from_millis(300)).await;
        })
    })));
    split.agent.run_once().await.unwrap();
    let reported = report.recv().await.unwrap().unwrap();
    assert!((1..=2).contains(&reported), "{reported}");
    // Whatever the report named while the split completed, the plane
    // serves the children alone afterwards.
    let plan = reconcile(&split.control).await;
    let mut served: Vec<_> = plan.replicas.iter().map(|r| r.shard_id.as_str()).collect();
    served.sort_unstable();
    assert_eq!(served, ["s0-0", "s0-1"]);
}

/// The vector stream has the same rule as the document stream: a stream
/// open when the source closes is turned down, or its row is acknowledged
/// and is in the log, where the split's tail takes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_vector_stream_is_turned_down_or_logs_its_row() {
    let dir = tempdir("open-vectors");
    let node = NodeServiceImpl::open(shard_config(dir.join("shard")), None).unwrap();
    let (addr, _handle) = serve_node(node.clone()).await;
    let (rows, stream) = tokio::sync::mpsc::channel(1);
    let mut writer = client(&addr).await;
    let call = tokio::spawn(async move {
        writer
            .add_vectors(tokio_stream::wrappers::ReceiverStream::new(stream))
            .await
    });
    let mut health = client(&addr).await;
    while !health
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner()
        .ingest_active
    {
        tokio::task::yield_now().await;
    }
    let before = health.health(HealthRequest {}).await.unwrap().into_inner();
    node.fence_ingest("the shard has moved".to_string());
    let row = pipestream_search::pb::AddVectorsRequest::vectors_only(
        unit_vectors(1, DIM, 1),
        DIM as u32,
        pipestream_search::harness::TEST_MODEL,
    );
    rows.send(row).await.unwrap();
    drop(rows);
    let answer = call.await.unwrap();
    let after = health.health(HealthRequest {}).await.unwrap().into_inner();
    match answer {
        Err(refusal) => {
            assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
            assert!(
                refusal.message().contains("the shard has moved"),
                "{refusal}"
            );
            assert_eq!(after.num_vectors, 0, "{after:?}");
        }
        Ok(added) => {
            assert_eq!(added.into_inner().added, 1);
            assert_eq!(after.num_vectors, 1, "{after:?}");
            assert!(
                after.wal_high_watermark > before.wal_high_watermark,
                "the acknowledged row is in the log: {before:?} {after:?}"
            );
        }
    }
}
