//! Served shards holding chunked parents with vectors, and one scan of a
//! shard through each scan RPC.

use super::*;
use pipestream_search::harness::TEST_MODEL;

use pipestream_search::pb::{
    search_shard_request, search_shard_response, stream_search_request, stream_search_response,
    AddVectorsRequest, IntegerValue, SearchShardRequest, StartShardSearch, StartStreamSearch,
    StreamSearchRequest, StreamSearchResponse,
};

const DIM: usize = 8;
/// Shard `n` assigns global ids from `n * STRIDE`.
const STRIDE: u64 = 1_000;
/// More parents than any fleet here holds, so no floor rises and a
/// streamed group lists every chunk of its parent.
pub(super) const K: u32 = 16;
/// The integer column a placed fleet splits its shards by.
const YEAR: &str = "year";

pub(super) type NodeTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// One served shard of a fleet.
pub(super) struct Shard {
    pub(super) addr: String,
    pub(super) client: NodeServiceClient<Channel>,
    pub(super) handle: NodeTask,
}

/// Shard `n`'s configuration: persisted at `path` when it has one.
pub(super) fn shard_config(path: Option<&Path>, n: u64) -> NodeConfig {
    NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        slot_offset: n * STRIDE,
        integer_fields: vec![YEAR.to_string()],
        ..match path {
            Some(path) => config(path),
            None => NodeConfig {
                vector_embedding: pipestream_search::harness::test_embedding(DIM),
                analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                ..Default::default()
            },
        }
    }
}

/// The vector of chunk `row`: seeded, so every run scores alike.
pub(super) fn chunk_vector(row: usize) -> Vec<f32> {
    common::unit_vectors(row + 1, DIM, 0xF1EE_7C01)[row * DIM..].to_vec()
}

/// Start shard `n` empty, locked to the calibration every shard shares.
pub(super) async fn start_shard(path: Option<&Path>, n: u64) -> Shard {
    let (addr, handle) = common::start_empty_node(shard_config(path, n)).await;
    calibrated(addr, handle).await
}

/// The served node at `addr`, locked to the calibration every shard shares.
pub(super) async fn calibrated(addr: String, handle: NodeTask) -> Shard {
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let sample = common::unit_vectors(64, DIM, 0xC0_10CA7E);
    let (shift, scale) = common::fit_calibration(DIM, 4, &sample);
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, &shift, &scale,
        ))
        .await
        .unwrap();
    Shard {
        addr,
        client,
        handle,
    }
}

impl Shard {
    /// One chunk of parent `p`: its document, routed by the parent's key
    /// when `routed`, then its vector. Returns the chunk's global id.
    pub(super) async fn chunk(&mut self, p: u64, routed: bool, row: usize) -> u64 {
        self.dated_chunk(p, routed, row, None).await
    }

    /// [`Shard::chunk`], with the chunk's year when it has one.
    pub(super) async fn dated_chunk(
        &mut self,
        p: u64,
        routed: bool,
        row: usize,
        year: Option<i64>,
    ) -> u64 {
        let doc = AddDocumentsRequest {
            text: format!("opinion {p} chunk {row} court"),
            analysis: Some(body_spec()),
            lineage: Some(DocLineage {
                parent_id: parent_id(p),
                ..Default::default()
            }),
            integers: Vec::from_iter(year.map(|value| IntegerValue {
                field: YEAR.to_string(),
                value,
            })),
            ..Default::default()
        };
        let id = append_doc(&mut self.client, doc, routed.then(|| opinion_key(p))).await;
        pipestream_search::harness::add_vectors(
            &self.client,
            tokio_stream::iter([AddVectorsRequest::vectors_only(
                chunk_vector(row),
                DIM as u32,
                TEST_MODEL,
            )]),
        )
        .await
        .unwrap();
        id
    }
}

/// One `StreamSearch` scan of all the shard's rows, as its response frames;
/// `exact` scores the FP32 sidecar instead of the index.
pub(super) async fn stream_scan(
    client: &mut NodeServiceClient<Channel>,
    collapse: bool,
    exact: bool,
) -> tonic::Streaming<StreamSearchResponse> {
    let start = stream_search_request::Payload::Start(StartStreamSearch {
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: chunk_vector(0),
        collapse_parents: collapse,
        exact_fp32_scan: exact,
        ..Default::default()
    });
    let request = StreamSearchRequest {
        payload: Some(start),
    };
    let scan = client.stream_search(tokio_stream::iter([request])).await;
    scan.unwrap().into_inner()
}

/// Read a `StreamSearch` scan to its end: its answer.
pub(super) async fn stream_answer(mut scan: tonic::Streaming<StreamSearchResponse>) -> bool {
    let mut answer = None;
    while let Some(frame) = scan.message().await.unwrap() {
        if let Some(stream_search_response::Payload::Summary(end)) = frame.payload {
            answer = Some(end.parents_colocated);
        }
    }
    answer.expect("a summary")
}

/// The shard's own answers to one scan of all its rows: `[SearchShard,
/// StreamSearch, exact StreamSearch]`.
pub(super) async fn shard_answers(
    client: &mut NodeServiceClient<Channel>,
    collapse: bool,
) -> [bool; 3] {
    let start = search_shard_request::Payload::Start(StartShardSearch {
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: chunk_vector(0),
        k: K,
        collapse_parents: collapse,
        ..Default::default()
    });
    let request = SearchShardRequest {
        payload: Some(start),
    };
    let scan = client.search_shard(tokio_stream::iter([request])).await;
    let mut scan = scan.unwrap().into_inner();
    let mut done = None;
    while let Some(frame) = scan.message().await.unwrap() {
        if let Some(search_shard_response::Payload::Done(share)) = frame.payload {
            done = Some(share.parents_colocated);
        }
    }
    let stream = stream_answer(stream_scan(client, collapse, false).await).await;
    let exact = stream_answer(stream_scan(client, collapse, true).await).await;
    [done.expect("a Done"), stream, exact]
}
