//! Shared two-shard query_api fleet and selection/streaming query builders.

use super::*;
use common::faulty_node::serve_faulty_in_process;
use common::in_process_node::serve_in_process;
pub(crate) use pipestream_search::analyzer::TURBO_ANALYSIS_BACKEND;
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::link::NodeLink;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::MAX_MESSAGE_BYTES;

pub(crate) const DIM: usize = 64;
pub(crate) const SHARD_DOCS: usize = 4;
pub(crate) const N_DOCS: usize = 2 * SHARD_DOCS;
pub(crate) const COURTS: [&str; 3] = ["ca9", "ca2", "scotus"];

/// Corpus: doc i's text mentions "zebra" for even i, and every doc
/// carries `year = i` for filters. Vectors are the seeded unit corpus;
/// the test query vector is doc 0's own.
pub(crate) async fn start_fleet() -> (CoordinatorServiceImpl, Vec<f32>, Vec<ShardGuard>) {
    start_fleet_with_addrs().await.0
}

pub(crate) async fn start_fleet_with_addrs() -> (
    (CoordinatorServiceImpl, Vec<f32>, Vec<ShardGuard>),
    Vec<String>,
) {
    start_fleet_with_identities(false).await
}

pub(crate) fn fixture_identity(id: u64) -> Option<pipestream_search::pb::DocumentIdentity> {
    (id != 0).then(|| pipestream_search::pb::DocumentIdentity {
        document_key: [vec![0, 255], id.to_le_bytes().to_vec()].concat(),
        version: u64::MAX - id,
        chunk_ordinal: id.is_multiple_of(2).then_some(0),
    })
}

pub(crate) async fn start_fleet_with_identities(
    identities: bool,
) -> (
    (CoordinatorServiceImpl, Vec<f32>, Vec<ShardGuard>),
    Vec<String>,
) {
    let nodes = start_fleet_nodes(identities).await;
    let coordinator = CoordinatorServiceImpl::new(nodes.addrs.clone())
        .with_bm25(Some(nodes.analysis), Default::default());
    ((coordinator, nodes.qvec, nodes.handles), nodes.addrs)
}

/// The fleet's two loaded shards and its analysis sidecar, for a test that
/// builds its own coordinator over them.
pub(crate) struct FleetNodes {
    pub(crate) analysis: String,
    pub(crate) addrs: Vec<String>,
    pub(crate) qvec: Vec<f32>,
    pub(crate) handles: Vec<ShardGuard>,
}

pub(crate) async fn start_fleet_nodes(identities: bool) -> FleetNodes {
    let (analysis, mock) = start_mock_analysis().await;
    let mut handles = vec![ShardGuard::from(mock)];
    let mut addrs = Vec::new();
    for shard in 0..2 {
        let (addr, handle) = start_shard(fleet_shard_spec(shard, identities, &analysis)).await;
        addrs.push(addr);
        handles.push(handle);
    }
    FleetNodes {
        analysis,
        addrs,
        qvec: fleet_corpus()[..DIM].to_vec(),
        handles,
    }
}

pub(crate) fn fleet_corpus() -> Vec<f32> {
    unit_vectors(N_DOCS, DIM, 0xC0FE_0001)
}

pub(crate) fn fleet_document(id: usize, identities: bool) -> AddDocumentsRequest {
    let text = if id.is_multiple_of(2) {
        format!("zebra document {id}")
    } else {
        format!("plain document {id}")
    };
    AddDocumentsRequest {
        text,
        original_source: identities.then(|| common::protobuf_source("fixture", &id.to_string())),
        identity: identities.then(|| fixture_identity(id as u64)).flatten(),
        source_chunk_ordinal: if identities {
            fixture_identity(id as u64).and_then(|identity| identity.chunk_ordinal)
        } else {
            None
        },
        integers: vec![IntegerValue {
            field: "year".into(),
            value: id as i64,
        }],
        // A facet column and lineage for the sort and collapse tests: three
        // courts round-robin, parents in pairs, groups in fours.
        facets: vec![FacetValue {
            field: "court".into(),
            value: COURTS[id % 3].into(),
        }],
        lineage: Some(DocLineage {
            parent_id: (id / 2) as u64,
            group_id: (id / 4) as u64,
            span_start: 0,
            span_end: 0,
        }),
        ..Default::default()
    }
}

/// What shard `shard` of the fleet is configured with and holds.
pub(crate) fn fleet_shard_spec(shard: usize, identities: bool, analysis: &str) -> ShardSpec {
    let corpus = fleet_corpus();
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let start = shard * SHARD_DOCS;
    ShardSpec {
        config: NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: start as u64,
            analysis_addr: Some(analysis.to_string()),
            integer_fields: vec!["year".into()],
            facet_fields: vec!["court".into()],
            ..Default::default()
        },
        backend: Some(pipestream_search::harness::embedded_backend_request(
            DIM, 4, &shift, &scale,
        )),
        docs: (start..start + SHARD_DOCS)
            .map(|id| fleet_document(id, identities))
            .collect(),
        vectors: corpus[start * DIM..(start + SHARD_DOCS) * DIM].to_vec(),
        dim: DIM as u32,
    }
}

/// The fleet with shard 1 served twice by one node: at `primary` and at
/// `steady`, each through faults a test switches. `steady` answers unless
/// a test says otherwise. The nodes and the analysis are in this process,
/// so a test may run the fleet on a paused clock.
pub(crate) struct FaultyFleet {
    pub(crate) shard_0: String,
    /// Counts the calls shard 0 gets, and fails or holds them when a test
    /// says so.
    pub(crate) shard_0_calls: Faults,
    pub(crate) primary: String,
    pub(crate) steady: String,
    /// Counts the calls the steady address gets, and fails or holds them
    /// when a test says so.
    pub(crate) steady_calls: Faults,
    pub(crate) faults: Faults,
    pub(crate) qvec: Vec<f32>,
    links: [NodeLink; 3],
    _handles: [ShardGuard; 3],
    _dir: dir::TestDir,
}

impl FaultyFleet {
    pub(crate) async fn start() -> Self {
        Self::start_with_identities(false).await
    }

    pub(crate) async fn start_with_identities(identities: bool) -> Self {
        let analysis = TURBO_ANALYSIS_BACKEND;
        static FLEETS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let fleet = FLEETS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = dir::tempdir(&format!("fleet{fleet}"));
        let stored = |shard| {
            let mut spec = fleet_shard_spec(shard, identities, analysis);
            spec.config.index_path = Some(dir.join(format!("shard{shard}.tv")));
            spec.config.wal = true;
            spec.config.wal_buckets = 8;
            // Shards that are set alike share their lanes for exact scores. To wait for
            // another test's is to a paused clock as if nothing were left to do.
            spec.config.rerank_parallel = 100 + fleet as usize;
            spec
        };
        let spec_0 = stored(0);
        let node_0 = NodeServiceImpl::new(None, spec_0.config.clone());
        let shard_0_calls = Faults::default();
        let (link_0, shard_0) = serve_faulty_in_process(node_0, shard_0_calls.clone());
        load_linked_shard(link_0.clone(), spec_0).await;
        let spec = stored(1);
        let node = NodeServiceImpl::new(None, spec.config.clone());
        let faults = Faults::default();
        let (faulty_link, faulty) = serve_faulty_in_process(node.clone(), faults.clone());
        let steady_calls = Faults::default();
        let (steady_link, steady) = serve_faulty_in_process(node, steady_calls.clone());
        load_linked_shard(steady_link.clone(), spec).await;
        Self {
            shard_0: "in-process://shard-0".into(),
            shard_0_calls,
            primary: "in-process://shard-1-primary".into(),
            steady: "in-process://shard-1-steady".into(),
            steady_calls,
            faults,
            qvec: fleet_corpus()[..DIM].to_vec(),
            links: [link_0, faulty_link, steady_link],
            _handles: [shard_0.into(), faulty.into(), steady.into()],
            _dir: dir,
        }
    }

    /// [`Self::coordinator`] with `backend` for its vectors, built from the
    /// rows the shards hold now.
    pub(crate) async fn over(&self, backend: ClusteredTurboVecBackend) -> CoordinatorServiceImpl {
        let nodes = vec![self.node(0), self.node(1)];
        let built_from = pipestream_search::harness::sealed_backend_rows(nodes).await;
        self.coordinator().with_clustered_turbovec(
            backend,
            "vector",
            pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
            built_from,
        )
    }

    /// Shard `shard`'s node, past the faults of shard 1's primary address.
    pub(crate) fn node(&self, shard: usize) -> NodeLink {
        self.links[[0, 2][shard]].clone()
    }

    /// A coordinator over nodes of the fleet, given by address.
    pub(crate) fn coordinator_of(&self, nodes: &[&String]) -> CoordinatorServiceImpl {
        let nodes = nodes.iter().map(|node| node.to_string()).collect();
        let coordinator = CoordinatorServiceImpl::new(nodes)
            .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default());
        [&self.shard_0, &self.primary, &self.steady]
            .into_iter()
            .zip(&self.links)
            .fold(coordinator, |coordinator, (addr, link)| {
                coordinator.with_link(addr, link.clone())
            })
    }

    /// Shard 1's node without the faults: for a change behind a query's back.
    pub(crate) fn steady_link(&self) -> NodeLink {
        self.links[2].clone()
    }

    /// A coordinator over shard 0 and shard 1's primary that accepts a
    /// partial answer unless a request refuses one.
    pub(crate) fn coordinator(&self) -> CoordinatorServiceImpl {
        self.coordinator_of(&[&self.shard_0, &self.primary])
            .with_allow_partial_results(true)
    }

    /// [`Self::coordinator`] with a relay before shard 0. A relay names no
    /// rows, so the versions of both shards are read again at a query's end.
    pub(crate) fn beside_a_relay(&self) -> CoordinatorServiceImpl {
        let below = std::sync::Arc::new(self.coordinator_of(&[&self.shard_0]));
        let relay = pipestream_search::relay::RelayService::new(below);
        let (link, _) = serve_in_process(relay.into_server(MAX_MESSAGE_BYTES));
        let name = "in-process://relay".to_string();
        self.coordinator_of(&[&name, &self.primary])
            .with_link(&name, link)
            .with_allow_partial_results(true)
    }

    /// [`Self::coordinator`] with shard 1's steady address as its replica.
    pub(crate) fn replicated(&self) -> CoordinatorServiceImpl {
        self.coordinator()
            .with_replicas(vec![None, Some(self.steady.clone())])
    }
}

/// `response` encoded without the transport its dense selection ran over.
/// A `QueryStream` streams its selection where a unary `Query` on a
/// coordinator without `--stream-search` does not; each receipt names its
/// own transport, and everything else must match byte for byte.
pub(crate) fn encoded_answer(response: &QueryResponse) -> Vec<u8> {
    use prost::Message;
    let mut answer = response.clone();
    if let Some(dense) = answer.dense_execution.as_mut() {
        dense.shape = 0;
        dense.unary_reason = 0;
    }
    answer.encode_to_vec()
}

/// The shard timeout of a request a silent shard holds up.
pub(crate) const SHARD_TIMEOUT_MS: u32 = 300;

pub(crate) fn rows(response: &QueryResponse) -> Vec<(u64, u32)> {
    response
        .hits
        .iter()
        .map(|hit| (hit.doc_id, hit.score.to_bits()))
        .collect()
}

pub(crate) fn coverage(
    planned: u32,
    complete: u32,
    missing: u32,
) -> Option<pipestream_search::pb::QueryCoverage> {
    Some(pipestream_search::pb::QueryCoverage {
        shards_planned: planned,
        shards_complete: complete,
        shards_partial: 0,
        shards_missing: missing,
        timed_out: false,
    })
}

pub(crate) fn lexical_leaf(id: &str, text: &str) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: id.to_string(),
            query: Some(search_query::Query::Lexical(LexicalQuery {
                text: text.to_string(),
                ..Default::default()
            })),
        })),
    }
}

pub(crate) fn dense_leaf(id: &str, vector: &[f32]) -> SelectionQuery {
    common::dense_selection(
        id,
        vector.to_vec(),
        DenseExecutionMode::Exhaustive as i32,
        0,
    )
}

pub(crate) fn fp32_dense_leaf(id: &str, vector: &[f32]) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: id.to_string(),
            query: Some(search_query::Query::Dense(DenseQuery {
                field: "vector".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector: vector.to_vec(),
                execution_mode: pipestream_search::pb::DenseExecutionMode::Balanced as i32,
                precision: pipestream_search::pb::DensePrecisionRequest::Fp32 as i32,
                ..Default::default()
            })),
        })),
    }
}

pub(crate) fn cel_filter(id: &str, cel: &str) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Filter(FilterQuery {
            id: id.to_string(),
            predicate: Some(pipestream_search::pb::filter_query::Predicate::Cel(
                cel.to_string(),
            )),
        })),
    }
}

pub(crate) fn composite(
    operator: SelectionOperator,
    clauses: Vec<SelectionQuery>,
    strategy: Option<selection_score_strategy::Strategy>,
) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: operator as i32,
            clauses,
            scoring: strategy.map(|s| SelectionScoreStrategy { strategy: Some(s) }),
        })),
    }
}

pub(crate) fn boolean(
    must: Vec<SelectionQuery>,
    should: Vec<SelectionQuery>,
    must_not: Vec<SelectionQuery>,
    minimum_should_match: u32,
    aggregate: Option<AggregateRequest>,
) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Boolean(BooleanQuery {
            must,
            should,
            must_not,
            minimum_should_match,
            maximum_should_match: 0,
            aggregate,
        })),
    }
}

pub(crate) async fn query(
    coordinator: &CoordinatorServiceImpl,
    req: QueryRequest,
) -> Result<QueryResponse, tonic::Status> {
    coordinator
        .query(Request::new(req))
        .await
        .map(|r| r.into_inner())
}

pub(crate) async fn streamed_query(
    coordinator: &CoordinatorServiceImpl,
    query: Option<QueryRequest>,
) -> Vec<QueryStreamResponse> {
    let mut inbound = coordinator
        .query_stream(Request::new(QueryStreamRequest {
            collection: String::new(),
            query,
        }))
        .await
        .expect("QueryStream opens")
        .into_inner();
    let mut events = Vec::new();
    while let Some(event) = inbound.next().await {
        let event = event.expect("well-formed stream");
        events.push(event);
    }
    events
}

pub(crate) fn stream_parts(
    events: &[QueryStreamResponse],
) -> (Vec<&QueryStreamRevision>, &QueryStreamCompletion) {
    let mut revisions = Vec::new();
    let mut completion = None;
    for event in events {
        match event.payload.as_ref().expect("stream event payload") {
            query_stream_response::Payload::Revision(revision) => revisions.push(revision),
            query_stream_response::Payload::Completion(done) => {
                assert!(
                    completion.replace(done).is_none(),
                    "one terminal certificate"
                );
            }
        }
    }
    let completion = completion.expect("terminal completion certificate");
    assert!(matches!(
        events.last().and_then(|event| event.payload.as_ref()),
        Some(query_stream_response::Payload::Completion(_))
    ));
    (revisions, completion)
}
