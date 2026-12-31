//! A node was cut off, and another one took over and got more rows. When the first
//! one is back it has a ready copy without them, which must not answer a search as
//! if it had them all.

use super::*;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddVectorsRequest, Bm25SearchRequest, FusionMode, HybridLegOptions, HybridSearchRequest,
    QueryStatus, SearchRequest,
};

/// Rows that only the new primary has.
const MORE: usize = 20;
/// How late a slow node answers. A coordinator asks the replica long before.
const LATE: Duration = Duration::from_millis(100);
const WORDS: &str = "court appeal claim denied brief steps reporter motion";

/// `a` had the primary copy, and `b` has it now, with `MORE` rows.
struct Cluster {
    coordinator: CoordinatorServiceImpl,
    a: NodeAgent,
    b: NodeAgent,
    addr_a: String,
    addr_b: String,
}

async fn whole_rows(addr: &str, from: usize, to: usize) {
    ingest_documents(addr, from, to).await;
    let vectors = unit_vectors(to, DIM, 0x5EED_CA11)[from * DIM..].to_vec();
    let model = pipestream_search::harness::TEST_MODEL;
    let vectors = AddVectorsRequest::vectors_only(vectors, DIM as u32, model);
    let client = client(addr).await;
    let added =
        pipestream_search::harness::add_vectors(&client, tokio_stream::iter([vectors])).await;
    assert_eq!(added.unwrap().into_inner().added as usize, to - from);
    flush(addr).await;
}

/// The node of `a`, with `DOCS` rows.
async fn first_node(index_path: PathBuf) -> (NodeServiceImpl, String) {
    let node = NodeServiceImpl::open(shard_config(index_path), None).unwrap();
    let (addr, _) = serve_node(node.clone()).await;
    let corpus = unit_vectors(2_000, DIM, 0xCA11_0001);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &corpus);
    let backend =
        pipestream_search::harness::embedded_backend_request(DIM, BIT_WIDTH, &shift, &scale);
    let mut client = client(&addr).await;
    client.configure_vector_backend(backend).await.unwrap();
    whole_rows(&addr, 0, DOCS).await;
    (node, addr)
}

/// A coordinator, and the control plane that publishes its routes there.
async fn control(dir: &std::path::Path, addr_a: &str) -> (CoordinatorServiceImpl, String) {
    let coordinator = CoordinatorServiceImpl::new(vec![addr_a.to_string()])
        .with_topology_generation(1)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let policy = ControlPolicy {
        replication_factor: 2,
        split_rows: u64::MAX,
        merge_rows: 0,
        compact_segments: u32::MAX,
        compact_tombstone_ppm: 1_000_000,
        ..Default::default()
    };
    let plane = DurableControlPlane::open(dir.join("control.json"), policy).unwrap();
    plane
        .bootstrap_topology(1, &coordinator.current_topology_routes())
        .unwrap();
    let service = ClusterControlService::new(plane).with_coordinator(coordinator.clone());
    (coordinator, serve_control(service).await)
}

/// `a` loses its lease while its process lives on. `b` takes over and gets rows.
/// Then `a` is back.
async fn cluster_with_a_former_primary(dir: &std::path::Path) -> Cluster {
    let (node_a, addr_a) = first_node(dir.join("a/shard")).await;
    let (coordinator, control) = control(dir, &addr_a).await;
    let served = ServedShard::configured("s0", node_a, addr_a.clone(), Some((0, u64::MAX)));
    let config = agent_config("a", dir.join("a-data"), &control, &addr_a, 4_000);
    let a = NodeAgent::new(config, vec![served]);
    a.register().await.unwrap();
    assert_eq!(a.report_all().await.unwrap(), 1);
    let heartbeat = Heartbeat::start(&a);
    let config = agent_config(
        "b",
        dir.join("b-data"),
        &control,
        "http://127.0.0.1:1",
        60_000,
    );
    let b = NodeAgent::new(config, Vec::new());
    b.register().await.unwrap();
    reconcile(&control).await;
    b.run_once().await.unwrap();
    let addr_b = b.shard_addr("s0").unwrap();
    let before = coordinator.current_topology_routes();
    assert_eq!(before[0].replica.as_ref(), Some(&addr_b), "b has every row");

    heartbeat.stop().await;
    // Without this one `a` would never hear that it does not have the only copy any more.
    // It would go on without a lease, and nobody could take its place.
    a.renew().await.unwrap();
    let taken_over = async {
        while record(&reconcile(&control).await, "b").unwrap().role() != ShardReplicaRole::Primary {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let limit = Duration::from_secs(30);
    tokio::time::timeout(limit, taken_over).await.unwrap();
    // `b` reads in the plan that it leads now, and takes rows.
    b.run_once().await.unwrap();
    whole_rows(&addr_b, DOCS, DOCS + MORE).await;
    b.report_all().await.unwrap();
    a.register().await.unwrap();
    a.report_all().await.unwrap();
    let plan = reconcile(&control).await;
    assert!(record(&plan, "a").unwrap().ready, "{plan:?}");
    Cluster {
        coordinator,
        a,
        b,
        addr_a,
        addr_b,
    }
}

/// How many rows each kind of search finds, or `None` where it says that it lacks
/// some, or fails.
async fn found(coordinator: CoordinatorServiceImpl) -> Vec<(&'static str, Option<usize>)> {
    let rows = |status: i32, hits: usize| (status == QueryStatus::Success as i32).then_some(hits);
    let (field, model) = ("vector", pipestream_search::harness::TEST_MODEL);
    let (vector, k) = (unit_vectors(1, DIM, 7), 100);
    let by_words = Bm25SearchRequest {
        text: WORDS.into(),
        k,
        analysis: Some(pipestream_search::analyzer::body_spec()),
        ..Default::default()
    };
    let by_vector = SearchRequest {
        field: field.into(),
        embedding_model: model.into(),
        vector: vector.clone(),
        k,
        ..Default::default()
    };
    let by_both = HybridSearchRequest {
        field: field.into(),
        embedding_model: model.into(),
        text: WORDS.into(),
        vector,
        k,
        analysis: Some(pipestream_search::analyzer::body_spec()),
        legs: Some(HybridLegOptions {
            leg_k: k,
            fusion_mode: FusionMode::GlobalRank as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let words = coordinator.bm25_search(tonic::Request::new(by_words)).await;
    let vectors = coordinator.search(tonic::Request::new(by_vector)).await;
    let both = coordinator
        .hybrid_search(tonic::Request::new(by_both))
        .await;
    let words = words.ok().map(|it| it.into_inner());
    let vectors = vectors.ok().map(|it| it.into_inner());
    let both = both.ok().map(|it| it.into_inner());
    vec![
        ("words", words.and_then(|it| rows(it.status, it.hits.len()))),
        (
            "vector",
            vectors.and_then(|it| rows(it.status, it.hits.len())),
        ),
        ("both", both.and_then(|it| rows(it.status, it.hits.len()))),
    ]
}

/// An address that leads to `addr` by a slow network: what is sent back is a moment late.
async fn slow_way_to(addr: &str) -> String {
    let to = addr.strip_prefix("http://").unwrap().to_string();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (asks, _) = listener.accept().await.unwrap();
            let answers = TcpStream::connect(&to).await.unwrap();
            let (mut from_client, mut to_client) = asks.into_split();
            let (mut from_node, mut to_node) = answers.into_split();
            tokio::spawn(async move { tokio::io::copy(&mut from_client, &mut to_node).await });
            tokio::spawn(async move {
                let mut bytes = vec![0; 64 << 10];
                while let Ok(read @ 1..) = from_node.read(&mut bytes).await {
                    tokio::time::sleep(LATE).await;
                    if to_client.write_all(&bytes[..read]).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    slow
}

/// The new primary is slow, or gone. No kind of search takes the rows of the former
/// one for all there are, streamed or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_former_primary_does_not_answer_for_the_new_one() {
    let dir = tempdir("former-primary");
    let it = cluster_with_a_former_primary(&dir).await;
    let route = it.coordinator.current_topology_routes().remove(0);
    assert_eq!(route.addr, it.addr_b);
    let over = |primary: &str, streams| {
        CoordinatorServiceImpl::new(vec![primary.to_string()])
            .with_replicas(vec![route.replica.clone()])
            .with_bm25(
                Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                Default::default(),
            )
            .with_allow_partial_results(true)
            .with_stream_search(streams)
            .with_bm25_stream(streams)
            .with_limits(FanoutLimits {
                hedge_delay: Some(Duration::from_millis(5)),
                ..Default::default()
            })
    };
    let slow = slow_way_to(&it.addr_b).await;
    for streams in [true, false] {
        for (kind, rows) in found(over(&slow, streams)).await {
            assert_eq!(rows, Some(DOCS + MORE), "{kind}, streams {streams}");
        }
    }
    // Each connection ends at once.
    let gone = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", gone.local_addr().unwrap());
    tokio::spawn(async move { while gone.accept().await.is_ok() {} });
    for streams in [true, false] {
        for (kind, rows) in found(over(&addr, streams)).await {
            assert_eq!(rows, None, "{kind} without b, streams {streams}");
        }
    }
    assert_ne!(route.replica.as_ref(), Some(&it.addr_a));
    assert_eq!(route.replica, None, "no other copy has every row");
    it.a.stop();
    it.b.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
