//! A replica takes its primary's rows in passes. Between two of them it lacks the
//! newest ones, and a coordinator that hedges can take its answer. Then the answer
//! says that a replica gave it.

use super::*;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddVectorsRequest, AggregateOp, AggregateRequest, Aggregation,
    Bm25SearchRequest, BooleanQuery, DenseExecutionMode, FusionMode, HybridLegOptions,
    HybridSearchRequest, LexicalQuery, QueryHit, QueryIssue, QueryIssueReason, QueryRequest,
    SearchQuery, SearchRequest, SelectionQuery,
};

/// Rows that the primary has taken since the replica's last pass.
const MORE: usize = 20;
/// How late a slow node answers. A coordinator asks the replica long before.
const LATE: Duration = Duration::from_millis(100);
const WORDS: &str = "court appeal claim denied brief steps reporter motion";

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

/// A coordinator over `addr_a`, and the control plane that publishes its routes there.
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

fn by_words() -> SelectionQuery {
    let words = LexicalQuery {
        text: WORDS.into(),
        analysis: Some(pipestream_search::analyzer::body_spec()),
        ..Default::default()
    };
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "words".into(),
            query: Some(search_query::Query::Lexical(words)),
        })),
    }
}

/// `Query` by words, by a vector, and by both.
fn queries() -> [(&'static str, QueryRequest); 3] {
    let exhaustive = DenseExecutionMode::Exhaustive as i32;
    let vector = || common::dense_selection("vector", unit_vectors(1, DIM, 7), exhaustive, 0);
    let both = SelectionQuery {
        node: Some(selection_query::Node::Boolean(BooleanQuery {
            should: vec![by_words(), vector()],
            ..Default::default()
        })),
    };
    [
        ("query by words", by_words()),
        ("query by vector", vector()),
        ("query by both", both),
    ]
    .map(|(name, selection)| {
        let request = QueryRequest {
            k: 100,
            selection: Some(selection),
            ..Default::default()
        };
        (name, request)
    })
}

/// What each kind of search finds, and what its answer says.
async fn answers(coordinator: CoordinatorServiceImpl) -> Vec<(&'static str, usize, Vec<i32>)> {
    let (field, model) = ("vector", pipestream_search::harness::TEST_MODEL);
    let (vector, k) = (unit_vectors(1, DIM, 7), 100);
    let analysis = Some(pipestream_search::analyzer::body_spec());
    let words = Bm25SearchRequest {
        text: WORDS.into(),
        k,
        analysis: analysis.clone(),
        ..Default::default()
    };
    let vectors = SearchRequest {
        field: field.into(),
        embedding_model: model.into(),
        vector: vector.clone(),
        k,
        ..Default::default()
    };
    let both = HybridSearchRequest {
        field: field.into(),
        embedding_model: model.into(),
        text: WORDS.into(),
        vector,
        k,
        analysis,
        legs: Some(HybridLegOptions {
            leg_k: k,
            fusion_mode: FusionMode::GlobalRank as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let words = coordinator.bm25_search(tonic::Request::new(words)).await;
    let words = words.unwrap().into_inner();
    let vectors = coordinator.search(tonic::Request::new(vectors)).await;
    let vectors = vectors.unwrap().into_inner();
    let both = coordinator.hybrid_search(tonic::Request::new(both)).await;
    let both = both.unwrap().into_inner();
    let reasons = |issues: &[QueryIssue]| issues.iter().map(|issue| issue.reason).collect();
    let mut all = vec![
        ("words", words.hits.len(), reasons(&words.issues)),
        ("vector", vectors.hits.len(), reasons(&vectors.issues)),
        ("both", both.hits.len(), reasons(&both.issues)),
    ];
    for (name, request) in queries() {
        let answer = coordinator.query(tonic::Request::new(request)).await;
        let answer = answer.unwrap().into_inner();
        all.push((name, answer.hits.len(), reasons(&answer.issues)));
    }
    let rows = AggregateRequest {
        aggregations: vec![Aggregation {
            name: "rows".into(),
            expression: "1".into(),
            op: AggregateOp::Count as i32,
            ..Default::default()
        }],
        ..Default::default()
    };
    let count = coordinator.aggregate(tonic::Request::new(rows)).await;
    let count = count.unwrap().into_inner();
    all.push(("count", count.matched as usize, reasons(&count.issues)));
    all
}

/// The replica gives the first page, and the next one from there. The primary has other
/// rows than the cursor names, so it does not go on with it.
async fn check_the_next_page(hurried: CoordinatorServiceImpl) {
    let patient = hurried.clone().with_limits(FanoutLimits::default());
    for (kind, request) in queries() {
        let page = |cursor: String| {
            let mut page = request.clone();
            (page.k, page.cursor) = (10, cursor);
            tonic::Request::new(page)
        };
        let first = hurried.query(page(String::new())).await;
        let first = first.unwrap().into_inner();
        assert!(!first.next_cursor.is_empty(), "{kind}");
        let second = hurried.query(page(first.next_cursor.clone())).await;
        let second = second.unwrap().into_inner();
        assert_eq!((first.hits.len(), second.hits.len()), (10, 10), "{kind}");
        let ids = |hits: &[QueryHit]| hits.iter().map(|hit| hit.doc_id).collect::<Vec<_>>();
        let twice = ids(&second.hits);
        let twice = ids(&first.hits).into_iter().find(|id| twice.contains(id));
        assert_eq!(twice, None, "{kind}");
        let refused = patient.query(page(first.next_cursor)).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{kind}");
    }
}

/// Whether the replica answers or the primary, the answer has the rows of the one
/// that gave it, and names a replica when it was one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_says_that_a_replica_gave_it() {
    let dir = tempdir("lagging-replica");
    let (node_a, addr_a) = first_node(dir.join("a/shard")).await;
    let (coordinator, control) = control(&dir, &addr_a).await;
    let served = ServedShard::configured("s0", node_a, addr_a.clone(), Some((0, u64::MAX)));
    let config = agent_config("a", dir.join("a-data"), &control, &addr_a, 60_000);
    let a = NodeAgent::new(config, vec![served]);
    a.register().await.unwrap();
    assert_eq!(a.report_all().await.unwrap(), 1);
    let nowhere = "http://127.0.0.1:1";
    let config = agent_config("b", dir.join("b-data"), &control, nowhere, 60_000);
    let b = NodeAgent::new(config, Vec::new());
    b.register().await.unwrap();
    reconcile(&control).await;
    b.run_once().await.unwrap();
    whole_rows(&addr_a, DOCS, DOCS + MORE).await;
    a.report_all().await.unwrap();
    reconcile(&control).await;
    let route = coordinator.current_topology_routes().remove(0);
    assert_eq!(route.addr, addr_a);
    assert_eq!(route.replica, b.shard_addr("s0"), "b is still listed");

    let slow = slow_way_to(&addr_a).await;
    let over = |hedge_delay, streams| {
        CoordinatorServiceImpl::new(vec![slow.clone()])
            .with_replicas(vec![route.replica.clone()])
            .with_bm25(
                Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                Default::default(),
            )
            .with_stream_search(streams)
            .with_bm25_stream(streams)
            .with_limits(FanoutLimits {
                hedge_delay,
                ..Default::default()
            })
    };
    let hedge = Some(Duration::from_millis(5));
    let named = vec![QueryIssueReason::ReplicaAnswered as i32];
    for streams in [true, false] {
        for (kind, rows, issues) in answers(over(None, streams)).await {
            assert_eq!((rows, issues), (DOCS + MORE, vec![]), "{kind}, {streams}");
        }
        for (kind, rows, issues) in answers(over(hedge, streams)).await {
            // These two never ask a replica.
            let by_primary = ["words", "both"].contains(&kind);
            let expected = match by_primary {
                true => (DOCS + MORE, vec![]),
                false => (DOCS, named.clone()),
            };
            assert_eq!((rows, issues), expected, "{kind}, streams {streams}");
        }
    }
    check_the_next_page(over(hedge, true)).await;
    b.run_once().await.unwrap();
    for (kind, rows, issues) in answers(over(hedge, true)).await {
        // The replica has them all now, which the coordinator can't tell.
        assert_eq!(rows, DOCS + MORE, "{kind}");
        assert_eq!(!issues.is_empty(), !["words", "both"].contains(&kind));
    }
    a.stop();
    b.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
