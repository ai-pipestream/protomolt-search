//! Single-leaf collapse depth invariants: fixed pools under `QueryRequest.aggregate`
//! and Stage-2 reranking never deepen across pages, while deepening single-leaf
//! collapse seeds resumed cursor pages directly at `(cursor.rank + k).min(max_k)`.
#![cfg(feature = "net")]

use pipestream_search::harness::TEST_MODEL;
use std::{
    convert::Infallible,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use bytes::Bytes;
use http_body::{Body as HttpBody, Frame};
use pipestream_search::{
    analyzer::{body_spec, TURBO_ANALYSIS_BACKEND},
    coordinator::CoordinatorServiceImpl,
    harness::{embedded_backend_request, fit_calibration, nodelay_incoming, unit_vectors},
    link::NodeLink,
    node::{NodeConfig, NodeServiceImpl},
    pb::{self, search_query::Query as Sq, search_service_server::SearchService},
    turbo_bridge::rerank::{RerankBackend, RerankSpec},
    MAX_MESSAGE_BYTES,
};
use prost::Message;
use tokio::task::JoinHandle;
use tonic::{
    body::Body,
    codegen::{http, Service},
    server::NamedService,
    transport::{Error as TransportError, Server},
    Code, Request, Status,
};

const DIM: usize = 32;
const TIERS: usize = 5;
const SHARDS: usize = 2;
const COURTS: [&str; 3] = ["ca9", "ca2", "scotus"];
const RERANK_QUERY: &str = "maritime appellate constitutional jurisdiction appeal";
const TIER_TEXTS: [&str; TIERS] = [
    "zebra zebra zebra zebra zebra boiler",
    "zebra zebra zebra zebra boiler plant",
    "zebra zebra zebra boiler plant appeal",
    "zebra zebra boiler plant valve gauge",
    "zebra maritime appellate constitutional jurisdiction appeal",
];
const TIER_COSINES: [f32; TIERS] = [1.0, 0.75, 0.45, 0.10, -0.40];
type BodyFrame = Result<Frame<Bytes>, Status>;

struct DepthTapBody {
    inner: Body,
    method: Option<String>,
    buf: Vec<u8>,
    depths: Arc<Mutex<Vec<u32>>>,
}

impl HttpBody for DepthTapBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<BodyFrame>> {
        let polled = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &polled {
            if let (Some(method), Some(data)) = (self.method.clone(), frame.data_ref()) {
                self.buf.extend_from_slice(data);
                if let Some(k) = decode_first_k(&method, &self.buf) {
                    self.depths.lock().unwrap().push(k);
                    self.method = None;
                }
            }
        }
        polled
    }
}

fn decode_first_k(method: &str, buf: &[u8]) -> Option<u32> {
    let len = u32::from_be_bytes(buf.get(1..5)?.try_into().ok()?) as usize;
    let payload = buf.get(5..5 + len)?;
    assert_eq!(buf[0], 0);
    Some(match method {
        "Bm25Query" => pb::Bm25QueryRequest::decode(payload).unwrap().k,
        "SearchShard" => match pb::SearchShardRequest::decode(payload).unwrap().payload {
            Some(pb::search_shard_request::Payload::Start(s)) => s.k,
            other => panic!("expected vector shard start, got {other:?}"),
        },
        _ => return None,
    })
}

#[derive(Clone)]
struct TappedNode<S> {
    inner: S,
    depths: Arc<Mutex<Vec<u32>>>,
}

impl<S: NamedService> NamedService for TappedNode<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<http::Request<Body>> for TappedNode<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let name = request.uri().path().rsplit('/').next().unwrap_or("");
        let method = matches!(name, "Bm25Query" | "SearchShard").then(|| name.to_owned());
        let depths = Arc::clone(&self.depths);
        let wrap = |inner| {
            let buf = Vec::new();
            Body::new(DepthTapBody {
                inner,
                method,
                buf,
                depths,
            })
        };
        self.inner.call(request.map(wrap))
    }
}

struct Fleet {
    coord: CoordinatorServiceImpl,
    qvec: Vec<f32>,
    depths: Vec<Arc<Mutex<Vec<u32>>>>,
    tasks: Vec<JoinHandle<Result<(), TransportError>>>,
}

impl Drop for Fleet {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Fleet {
    fn take_depths(&self) -> Vec<Vec<u32>> {
        let drain = |d: &Arc<Mutex<Vec<u32>>>| std::mem::take(&mut *d.lock().unwrap());
        self.depths.iter().map(drain).collect()
    }

    fn assert_depths(&self, want: &[u32], label: &str) {
        assert_eq!(self.take_depths(), [want, want], "{label}");
    }

    fn reranking(&self) -> CoordinatorServiceImpl {
        let mut spec = RerankSpec::new(RerankBackend::DeterministicCalibrated {
            platt_slope: 2.2,
            platt_intercept: -0.4,
        });
        spec.shortlist_size = 32;
        self.coord.clone().with_rerank_spec(spec)
    }

    fn leaves(&self) -> [(&'static str, pb::SelectionQuery); 2] {
        let (lex, vec) = (lexical_leaf(), dense_leaf(&self.qvec, ""));
        [("lexical", lex), ("dense", vec)]
    }

    async fn assert_short(&self, c: &CoordinatorServiceImpl, r: pb::QueryRequest, pool_k: u32) {
        let _ = self.take_depths();
        let err = SearchService::query(c, Request::new(r)).await.unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
        let needle = format!("selection_k = {pool_k}");
        assert!(err.message().contains(&needle), "{err}");
        self.assert_depths(&[pool_k], "short pool");
    }
}

fn build_tier_vectors() -> (Vec<f32>, Vec<f32>) {
    let basis = unit_vectors(TIERS + 1, DIM, 0x3970_C011);
    let q = basis[..DIM].to_vec();
    let mut tier_vecs = Vec::with_capacity(TIERS * DIM);
    for (tier, &cos) in TIER_COSINES.iter().enumerate() {
        let raw = &basis[(tier + 1) * DIM..(tier + 2) * DIM];
        let dot: f32 = raw.iter().zip(&q).map(|(a, b)| a * b).sum();
        let orth: Vec<f32> = raw.iter().zip(&q).map(|(a, b)| a - dot * b).collect();
        let norm = orth.iter().map(|x| x * x).sum::<f32>().sqrt();
        let sin = (1.0 - cos * cos).max(0.0).sqrt();
        for d in 0..DIM {
            tier_vecs.push(cos * q[d] + sin * (orth[d] / norm));
        }
    }
    (q, tier_vecs.repeat(SHARDS))
}

async fn start_fleet() -> Fleet {
    let (qvec, corpus) = build_tier_vectors();
    let cal = fit_calibration(DIM, 4, &corpus);
    let (mut addrs, mut depths, mut tasks) = (Vec::new(), Vec::new(), Vec::new());
    for shard in 0..SHARDS {
        let node = build_shard_node(shard, &corpus, (&cal.0, &cal.1)).await;
        let log = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let tapped = TappedNode {
            inner: NodeServiceImpl::into_server(node, MAX_MESSAGE_BYTES),
            depths: Arc::clone(&log),
        };
        tasks.push(tokio::spawn(
            Server::builder()
                .add_service(tapped)
                .serve_with_incoming(nodelay_incoming(listener)),
        ));
        addrs.push(format!("http://{addr}"));
        depths.push(log);
    }
    // The depth asked of each shard is read off the one-answer calls.
    let coord = CoordinatorServiceImpl::new(addrs)
        .with_stream_search(false)
        .with_bm25_stream(false)
        .with_vector_field("vector", TEST_MODEL)
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.to_string()), Default::default());
    Fleet {
        coord,
        qvec,
        depths,
        tasks,
    }
}

async fn build_shard_node(shard: usize, corpus: &[f32], cal: (&[f32], &[f32])) -> NodeServiceImpl {
    let cfg = NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        slot_offset: (shard * TIERS) as u64,
        analysis_addr: Some(TURBO_ANALYSIS_BACKEND.to_string()),
        sentence_fields: vec!["body".into()],
        integer_fields: vec!["year".into()],
        facet_fields: vec!["court".into()],
        ..Default::default()
    };
    let node = Arc::new(NodeServiceImpl::new(None, cfg));
    let mut link = NodeLink::local(Arc::clone(&node));
    link.configure_vector_backend(embedded_backend_request(DIM, 4, cal.0, cal.1))
        .await
        .unwrap();
    let docs = (0..TIERS).map(move |t| {
        let (id, p, txt) = (shard * TIERS + t, ((t + 1) * 10) as u64, TIER_TEXTS[t]);
        let year = pb::IntegerValue {
            field: "year".into(),
            value: id as i64,
        };
        let court = pb::FacetValue {
            field: "court".into(),
            value: COURTS[t % 3].into(),
        };
        let lin = pb::DocLineage {
            parent_id: p,
            group_id: p,
            ..Default::default()
        };
        pb::AddDocumentsRequest {
            text: txt.into(),
            analysis: Some(body_spec()),
            integers: vec![year],
            facets: vec![court],
            lineage: Some(lin),
            ..Default::default()
        }
    });
    link.add_documents(tokio_stream::iter(docs)).await.unwrap();
    let vectors = corpus[shard * TIERS * DIM..(shard + 1) * TIERS * DIM].to_vec();
    let vecs = pb::AddVectorsRequest::vectors_only(vectors, DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(&link, tokio_stream::iter([vecs]))
        .await
        .unwrap();
    (*node).clone()
}

fn selection(id: &str, query: Sq) -> pb::SelectionQuery {
    let s = pb::SearchQuery {
        id: id.into(),
        query: Some(query),
    };
    pb::SelectionQuery {
        node: Some(pb::selection_query::Node::Search(s)),
    }
}

fn lexical_leaf() -> pb::SelectionQuery {
    let q = pb::LexicalQuery {
        text: "zebra".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    selection("lex", Sq::Lexical(q))
}

fn dense_leaf(vector: &[f32], query_text: &str) -> pb::SelectionQuery {
    let q = pb::DenseQuery {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: vector.to_vec(),
        execution_mode: pb::DenseExecutionMode::Exhaustive as i32,
        query_text: query_text.into(),
        ..Default::default()
    };
    selection("vec", Sq::Dense(q))
}

fn req(k: u32, sel_k: u32, sel: pb::SelectionQuery, cur: &str) -> pb::QueryRequest {
    let c = pb::CollapseSpec {
        column: "parent_id".into(),
        inner_hits: 2,
        ..Default::default()
    };
    pb::QueryRequest {
        k,
        selection_k: sel_k,
        selection: Some(sel),
        collapse: Some(c),
        cursor: cur.into(),
        ..Default::default()
    }
}

fn agg_req(k: u32, sel_k: u32, sel: pb::SelectionQuery, cur: &str) -> pb::QueryRequest {
    let op = pb::AggregateOp::Sum as i32;
    let sum = pb::Aggregation {
        name: "years".into(),
        expression: "year".into(),
        op,
        ..Default::default()
    };
    let agg = pb::AggregateRequest {
        aggregations: vec![sum],
        group_by: "court".into(),
        ..Default::default()
    };
    pb::QueryRequest {
        aggregate: Some(agg),
        ..req(k, sel_k, sel, cur)
    }
}

async fn q_ok(c: &CoordinatorServiceImpl, r: pb::QueryRequest) -> pb::QueryResponse {
    let res = SearchService::query(c, Request::new(r)).await.unwrap();
    res.into_inner()
}

fn hit_sig(resp: &pb::QueryResponse) -> Vec<(u64, u32, u32)> {
    let f = |h: &pb::QueryHit| (h.doc_id, h.score.to_bits(), h.rank);
    resp.hits.iter().map(f).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn collapse_with_pool_aggregate_keeps_pool_fixed_and_refuses_short_second_page() {
    let fleet = start_fleet().await;
    for (label, sel) in fleet.leaves() {
        let r0 = agg_req(2, 0, sel.clone(), "");
        fleet.assert_short(&fleet.coord, r0, 2).await;

        let page1 = q_ok(&fleet.coord, agg_req(2, 4, sel.clone(), "")).await;
        assert_eq!(page1.groups.len(), 2, "{label}");
        fleet.assert_depths(&[4], label);
        let agg = page1.aggregate.as_ref().expect("pool aggregate");
        let sum = agg.results.first().and_then(|r| match r.value {
            Some(pb::aggregate_result::Value::IntValue(v)) => Some(v),
            _ => None,
        });
        assert_eq!((agg.matched, sum), (4, Some(12)), "{label}");

        let r2 = agg_req(2, 4, sel, &page1.next_cursor);
        fleet.assert_short(&fleet.coord, r2, 4).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn collapse_with_stage2_reranker_refuses_short_pool_without_deepening() {
    let fleet = start_fleet().await;
    let rerank = fleet.reranking();
    let cases = [
        ("lexical", lexical_leaf(), "bm25_search"),
        ("dense", dense_leaf(&fleet.qvec, RERANK_QUERY), "search"),
    ];
    for (label, sel, prefix) in cases {
        let r0 = req(2, 0, sel.clone(), "");
        fleet.assert_short(&rerank, r0, 2).await;
        let page1 = q_ok(&rerank, req(2, 4, sel.clone(), "")).await;
        let want = format!("{prefix}:turbo_rerank+collapse");
        assert_eq!(
            (page1.executed.as_str(), page1.groups.len()),
            (want.as_str(), 2)
        );
        fleet.assert_depths(&[4], label);
        let r2 = req(2, 4, sel, &page1.next_cursor);
        fleet.assert_short(&rerank, r2, 4).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn collapse_with_stage2_reranker_stitches_cursor_pages_bitwise_inside_selection_k() {
    let fleet = start_fleet().await;
    let rerank = fleet.reranking();
    let sel = dense_leaf(&fleet.qvec, RERANK_QUERY);

    // Deeper Tier-4 rows (doc_ids 4 and 9) carry every rerank term and win rank 1 when
    // selection_k = 10 admits them, proving deepening past selection_k = 8 would reorder page 1.
    let widened = q_ok(&rerank, req(5, 10, sel.clone(), "")).await;
    assert!(matches!(widened.hits[0].doc_id, 4 | 9));

    let oracle = q_ok(&rerank, req(4, 8, sel.clone(), "")).await;
    assert_eq!(oracle.hits.len(), 4);
    let _ = fleet.take_depths();

    let page1 = q_ok(&rerank, req(2, 8, sel.clone(), "")).await;
    fleet.assert_depths(&[8], "reranked page 1");
    let page2 = q_ok(&rerank, req(2, 8, sel, &page1.next_cursor)).await;
    fleet.assert_depths(&[8], "reranked page 2");

    let mut stitched = hit_sig(&page1);
    stitched.extend(hit_sig(&page2));
    assert_eq!(stitched, hit_sig(&oracle));
    let mut groups = page1.groups;
    groups.extend(page2.groups);
    assert_eq!(groups, oracle.groups);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deepening_collapse_cursor_starts_at_rank_plus_k_and_refuses_past_max_k() {
    let fleet = start_fleet().await;
    let expected: &[&[u32]] = &[&[1], &[2, 4], &[3, 6], &[4, 8], &[5, 10], &[6, 12]];
    for (label, sel) in fleet.leaves() {
        let oracle = q_ok(&fleet.coord, req(5, 0, sel.clone(), "")).await;
        let _ = fleet.take_depths();
        let (mut cursor, mut paged) = (String::new(), Vec::new());
        for want in expected {
            let resp = q_ok(&fleet.coord, req(1, 0, sel.clone(), &cursor)).await;
            fleet.assert_depths(want, label);
            paged.extend(hit_sig(&resp));
            cursor = resp.next_cursor;
            if cursor.is_empty() {
                break;
            }
        }
        assert_eq!(paged, hit_sig(&oracle), "{label}");

        let capped = fleet.coord.clone().with_max_k(3);
        let p1 = q_ok(&capped, req(2, 0, sel.clone(), "")).await;
        fleet.assert_depths(&[2, 3], label);
        // The resumed page needs groups 3 and 4; the pool clamps to
        // max_k=3, holds fewer, and groups past it exist (the oracle has
        // five), so the page refuses instead of ending empty.
        let p2 = SearchService::query(&capped, Request::new(req(2, 0, sel, &p1.next_cursor)))
            .await
            .unwrap_err();
        fleet.assert_depths(&[3], label);
        assert_eq!(
            p2.code(),
            Code::InvalidArgument,
            "{label}: {}",
            p2.message()
        );
        assert!(
            p2.message().contains("max_k=3") && p2.message().contains("--max-k"),
            "{label}: {}",
            p2.message()
        );
    }
}
