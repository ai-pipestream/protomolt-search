//! The source and the children of a live reshard, and what each of them
//! has to hold.

use std::path::{Path, PathBuf};

use crate::common::faulty_node::{serve_faulty, Faults};
use crate::common::mock::start_mock_analysis;
use pipestream_search::analyzer::{analyze_batch_streams, body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::config::{ShardMap, ShardMapShard};
use pipestream_search::coordinator::{stable_routing_hash, CoordinatorServiceImpl};
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, test_embedding, unit_vectors, StatesHealth,
    TEST_MODEL,
};
use pipestream_search::node::{segments_root, NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, AnalysisSpec, ExactVectorRescoreRequest, FlushRequest,
    GetDocumentsRequest,
};
use pipestream_search::replication::{
    catch_up_children_once, encode_stable_keys, initialize_live_reshard, LiveChild,
    LiveReshardState, LiveSource, STABLE_KEYS_METADATA,
};
use pipestream_search::reshard::{resolve_gen, split_stable_logs_with, SplitRequest};
use pipestream_search::segments::SegmentCatalog;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::Request;

const DIM: usize = 8;
const CHILD_BASE: u64 = 10_000;

type Client = NodeServiceClient<Channel>;

/// The parts a row has. A document comes before its vector: a vector that
/// finds no document opens a row of its own.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Row {
    Full,
    Vector,
    Document,
}

/// The number comes first: the hash of a key moves little with its last
/// bytes, and the rows are to spread over the children.
fn key(row: usize) -> Vec<u8> {
    format!("{row} of the rows").into_bytes()
}

fn text(row: usize) -> String {
    format!("text of row {row}")
}

fn vector(row: usize) -> Vec<f32> {
    unit_vectors(1, DIM, 11 + row as u64)
}

/// The shard at `index_path`, opened and served behind `faults`.
async fn serve(
    index_path: PathBuf,
    slot_offset: u64,
    analysis: &str,
    faults: Faults,
) -> (NodeServiceImpl, String, Client) {
    let config = NodeConfig {
        index_path: Some(index_path),
        slot_offset,
        analysis_addr: Some(analysis.to_string()),
        vector_embedding: test_embedding(DIM),
        wal: true,
        ..Default::default()
    };
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, _server) = serve_faulty(node.clone(), faults).await;
    let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    (node, addr, client)
}

/// `message` as the one row of an append stream, under the key of `row`.
fn keyed<T>(row: usize, message: T) -> Request<tokio_stream::Iter<std::array::IntoIter<T, 1>>> {
    let keys = encode_stable_keys(&[key(row)]).unwrap();
    let mut request = Request::new(tokio_stream::iter([message]));
    let keys = MetadataValue::from_bytes(&keys);
    request
        .metadata_mut()
        .insert_bin(STABLE_KEYS_METADATA, keys);
    request
}

pub async fn add_vector(shard: &mut Client, row: usize) {
    let vector = AddVectorsRequest::vectors_only(vector(row), DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(shard, keyed(row, vector))
        .await
        .unwrap();
}

pub async fn add_document(shard: &mut Client, row: usize) {
    add_document_analyzed(shard, row, None).await;
}

async fn add_document_analyzed(shard: &mut Client, row: usize, analysis: Option<AnalysisSpec>) {
    let document = AddDocumentsRequest {
        text: text(row),
        analysis,
        open_from: shard.health_now().await.waits_for_vector,
        ..Default::default()
    };
    shard.add_documents(keyed(row, document)).await.unwrap();
}

pub async fn flush(shard: &mut Client) {
    shard.flush(FlushRequest {}).await.unwrap();
}

/// The shard being resharded, and every row it got.
pub struct Source {
    pub addr: String,
    node: NodeServiceImpl,
    client: Client,
    analysis: String,
    /// The analysis each document names.
    named: Option<AnalysisSpec>,
    rows: Vec<Row>,
}

impl Source {
    pub async fn start(root: &Path) -> Self {
        let (analysis, _server) = start_mock_analysis().await;
        Self::start_with(root, analysis, None).await
    }

    /// A source with the built-in analyzer, whose documents name it.
    pub async fn start_naming_the_analysis(root: &Path) -> Self {
        Self::start_with(root, NATIVE_ANALYSIS_BACKEND.into(), Some(body_spec())).await
    }

    async fn start_with(root: &Path, analysis: String, named: Option<AnalysisSpec>) -> Self {
        let path = root.join("source.tv");
        let (node, addr, mut client) = serve(path, 0, &analysis, Faults::default()).await;
        let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
        let backend = embedded_backend_request(DIM, 4, &shift, &scale);
        client.configure_vector_backend(backend).await.unwrap();
        Self {
            addr,
            node,
            client,
            analysis,
            named,
            rows: Vec::new(),
        }
    }

    /// Write `rows` and seal them into one segment. Documents alone are sealed as earlier
    /// versions did it for a client, so such logs are there.
    pub async fn write(&mut self, rows: &[Row]) {
        for row in rows {
            let number = self.rows.len();
            if matches!(row, Row::Full | Row::Document) {
                add_document_analyzed(&mut self.client, number, self.named.clone()).await;
            }
            if *row != Row::Document {
                add_vector(&mut self.client, number).await;
            }
            self.rows.push(*row);
        }
        self.node.flush_index().unwrap();
    }
}

pub struct Child {
    pub client: Client,
    pub faults: Faults,
    path: PathBuf,
    base: u64,
    range: (u64, u64),
}

impl Child {
    /// The rows of each segment the child has sealed.
    pub fn segments(&self) -> Vec<u64> {
        let manifest = SegmentCatalog::read_manifest(&segments_root(&self.path)).unwrap();
        let segments = manifest.map_or_else(Vec::new, |manifest| manifest.segments);
        segments.iter().map(|segment| segment.rows).collect()
    }

    /// The rows of `source` in the child's range.
    pub fn rows_of(&self, source: &Source) -> Vec<(usize, Row)> {
        let (lo, hi) = self.range;
        let routed = |row: usize| (lo..=hi).contains(&stable_routing_hash(&key(row)));
        let rows = source.rows.iter().copied().enumerate();
        rows.filter(|(row, _)| routed(*row)).collect()
    }

    /// Hold the child to the rows of `source` in its range: each document
    /// and each vector on the slot of its row, and nothing else.
    pub async fn assert_holds(&mut self, source: &Source, when: &str) {
        let slots: Vec<(u64, usize, Row)> = (self.base..)
            .zip(self.rows_of(source))
            .map(|(id, (row, parts))| (id, row, parts))
            .collect();
        let past_the_end = self.base + slots.len() as u64 + 1;
        let request = GetDocumentsRequest {
            doc_ids: (self.base..past_the_end).collect(),
            ..Default::default()
        };
        let stored = self.client.get_documents(request).await.unwrap();
        let stored: Vec<(u64, String)> = stored
            .into_inner()
            .documents
            .into_iter()
            .map(|document| (document.doc_id, document.text))
            .collect();
        let written: Vec<(u64, String)> = slots
            .iter()
            .filter(|(_, _, parts)| *parts != Row::Vector)
            .map(|(id, row, _)| (*id, text(*row)))
            .collect();
        assert_eq!(stored, written, "documents, {when}");
        for (id, row, parts) in slots {
            if parts != Row::Document {
                let nearest = self.nearest(row, past_the_end).await;
                assert_eq!(nearest, Some(id), "the vector of row {row}, {when}");
            }
        }
    }

    /// The id below `end` that holds exactly the vector of `row`.
    async fn nearest(&mut self, row: usize, end: u64) -> Option<u64> {
        let request = ExactVectorRescoreRequest {
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            vector: vector(row),
            candidate_ids: (self.base..end).collect(),
            ..Default::default()
        };
        let scored = self.client.exact_vector_rescore(request).await.unwrap();
        let hits = scored.into_inner().hits;
        let same = hits.iter().filter(|hit| hit.score > 0.999);
        same.map(|hit| hit.doc_id).next()
    }
}

/// A live reshard of `source` whose baseline is in place.
pub struct Reshard {
    pub state: LiveReshardState,
    pub children: Vec<Child>,
}

impl Reshard {
    pub async fn start(source: &Source, root: &Path, children: usize) -> Self {
        let path = root.join("source.tv");
        let gens = [resolve_gen(&pipestream_search::wal::wal_dir(&path)).unwrap()];
        let out = root.join(format!("{children}-children"));
        let runtime = tokio::runtime::Handle::current();
        let request = SplitRequest::new(&gens, children, &out)
            .slot_base(CHILD_BASE)
            .slot_stride(CHILD_BASE);
        let baseline = split_stable_logs_with(&request, &mut |documents| {
            let analyzed = analyze_batch_streams(&source.analysis, documents, 1);
            tokio::task::block_in_place(|| runtime.block_on(analyzed)).map_err(|e| e.to_string())
        })
        .unwrap();
        let (mut served, mut live) = (Vec::new(), Vec::new());
        for image in &baseline.images.children {
            let faults = Faults::default();
            let path = image.vector_path.clone();
            let (_, addr, client) = serve(
                path.clone(),
                image.slot_offset,
                &source.analysis,
                faults.clone(),
            )
            .await;
            served.push(Child {
                client,
                faults,
                path,
                base: image.slot_offset,
                range: (image.hash_lo, image.hash_hi),
            });
            live.push(LiveChild {
                addr,
                replica: None,
                hash_lo: image.hash_lo,
                hash_hi: image.hash_hi,
                slot_offset: image.slot_offset,
                base_vectors: 0,
                base_document_slots: 0,
                applied_vectors: 0,
                applied_documents: 0,
            });
        }
        let source = LiveSource {
            addr: source.addr.clone(),
            hash_lo: 0,
            hash_hi: u64::MAX,
            cutoff: baseline.source_cutoffs[0].clone(),
        };
        let state = initialize_live_reshard(source, 1, 2, live).await.unwrap();
        Self {
            state,
            children: served,
        }
    }

    pub async fn round(&mut self, when: &str) {
        self.state = catch_up_children_once(&self.state)
            .await
            .unwrap_or_else(|refusal| panic!("{when}: {refusal}"));
    }

    pub async fn refused_round(&mut self, when: &str) -> String {
        let round = catch_up_children_once(&self.state).await;
        round.map(|_| ()).expect_err(when)
    }

    pub async fn assert_holds(&mut self, source: &Source, when: &str) {
        for child in &mut self.children {
            child.assert_holds(source, when).await;
        }
    }
}

pub fn test_root(name: &str) -> crate::scratch::ScratchPath {
    let root = crate::scratch::scratch_path(&format!("live-tail-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// Serve a coordinator of one shard at `source`: its address and the file
/// of its live map.
pub async fn serve_coordinator(source: &str, root: &Path) -> (String, PathBuf) {
    let coordinator = CoordinatorServiceImpl::new(vec![source.to_string()])
        .with_topology_generation(1)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let service = coordinator.into_server(pipestream_search::MAX_MESSAGE_BYTES);
    let incoming = pipestream_search::harness::nodelay_incoming(listener);
    let server = tonic::transport::Server::builder().add_service(service);
    tokio::spawn(server.serve_with_incoming(incoming));
    let map = ShardMap {
        generation: 1,
        shards: vec![ShardMapShard {
            addr: source.to_string(),
            replica: None,
            slot_offset: Some(0),
            slot_limit: None,
            hash_lo: Some(0),
            hash_hi: Some(u64::MAX),
            placement: None,
        }],
        placement: None,
        derived: Vec::new(),
    };
    let path = root.join("shard-map.toml");
    std::fs::write(&path, toml::to_string(&map).unwrap()).unwrap();
    (addr, path)
}
