//! A collapsed search whose first run a lost shard's rows raised the floor
//! of. The run that takes its place starts from nothing.

use super::*;
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::pb::QueryStatus;
use std::future::Future;
use std::pin::Pin;
use tonic::body::Body;
use tonic::codegen::{http, Service};
use turbovec_grpc::{
    CoordinatorService, Index, IndexStore, NodeTable, ShardConfig, TurboVecService,
};

/// Holds the rows of each scan back until `shard` was asked for parents, so
/// until the rows of the other vector nodes are in.
#[derive(Clone)]
struct SecondToAnswer<S> {
    node: S,
    shard: Faults,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for SecondToAnswer<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<http::Request<Body>> for SecondToAnswer<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, S::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), S::Error>> {
        self.node.poll_ready(context)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let scan = request.uri().path().ends_with("/StreamSearch");
        let (answer, shard) = (self.node.call(request), self.shard.clone());
        Box::pin(async move {
            let answer = answer.await?;
            Ok(match scan {
                true => answer.map(|body| after_the_parents(body, shard)),
                false => answer,
            })
        })
    }
}

fn after_the_parents(mut body: Body, shard: Faults) -> Body {
    use http_body_util::BodyExt;
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        shard.wait_for_calls("ResolveParents", 1).await;
        while let Some(frame) = body.frame().await {
            if tx.send(frame).await.is_err() {
                return;
            }
        }
    });
    Body::new(http_body_util::StreamBody::new(ReceiverStream::new(rx)))
}

/// One vector node over the rows `ids` of the fleet's corpus.
async fn vector_node(ids: std::ops::Range<usize>, waits_for: Option<Faults>) -> ShardConfig {
    let corpus = fleet_corpus();
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let (codes, scales) = (Vec::new(), Vec::new());
    let mut index =
        turbovec::TurboQuantIndex::from_parts(Some(DIM), 4, 0, codes, scales, shift, scale)
            .unwrap();
    index
        .add_2d(&corpus[ids.start * DIM..ids.end * DIM], DIM)
        .unwrap();
    index.prepare();
    let store = IndexStore::new();
    let labels = ids.map(|id| id as u64).collect();
    let index_id = store.insert_labelled(Index::Positional(index), labels);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let node = TurboVecService::new(store).into_query_server();
    let mut server = tonic::transport::Server::builder();
    let router = match waits_for {
        Some(shard) => server.add_service(SecondToAnswer { node, shard }),
        None => server.add_service(node),
    };
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    tokio::spawn(router.serve_with_incoming(incoming));
    ShardConfig::with_index(address, index_id)
}

/// Rows 5 to 7 arrive first and are shard 1's: the best of them sets the
/// floor, above every row of shard 0. Then rows 0 to 4 arrive, and shard 1
/// fails the read of row 4's parent. Shard 0's rows are the answer: a run
/// that kept the floor would find none of them, and one that carried on
/// would keep rows of shard 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collapse_that_loses_a_shard_forgets_the_floor_its_rows_raised() {
    let fleet = FaultyFleet::start().await;
    let first = vector_node(SHARD_DOCS + 1..N_DOCS, None).await;
    let second = vector_node(0..SHARD_DOCS + 1, Some(fleet.faults.clone())).await;
    let provider = CoordinatorService::new(NodeTable::new(vec![first, second]));
    let coordinator = fleet.coordinator().with_clustered_turbovec(
        ClusteredTurboVecBackend::in_process(provider),
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
    );
    // Halfway between rows 4 and 5, and far from every other row.
    let corpus = fleet_corpus();
    let row = |id: usize| &corpus[id * DIM..(id + 1) * DIM];
    let between = row(SHARD_DOCS).iter().zip(row(SHARD_DOCS + 1));
    let vector: Vec<f32> = between.map(|(a, b)| a + b).collect();
    let length = vector.iter().map(|x| x * x).sum::<f32>().sqrt();
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: vector.iter().map(|x| x / length).collect(),
        k: 1,
        collapse_parents: true,
        allow_partial_results: Some(true),
        ..Default::default()
    };
    let down = tonic::Code::Unavailable;
    fleet.faults.take_down(down);
    let embedded = fleet.coordinator();
    let embedded = embedded.search(Request::new(request.clone())).await;
    fleet.faults.heal();
    let embedded = embedded.unwrap().into_inner();
    assert_eq!(embedded.hits.len(), 1);

    assert_eq!(fleet.faults.calls("ResolveParents"), 0);
    fleet.faults.refuse_after("ResolveParents", 1, down);
    let partial = coordinator.search(Request::new(request)).await;
    assert_eq!(fleet.faults.calls("ResolveParents"), 2);
    fleet.faults.heal();
    let partial = partial.unwrap().into_inner();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(partial.coverage, coverage(2, 1, 1));
    assert_eq!(partial.hits, embedded.hits);
}
