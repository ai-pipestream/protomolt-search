//! A stable baseline is cut from a source that keeps writing: every row is
//! in the baseline or in the live tail after it, and in one of them only.

use std::path::PathBuf;

use tokio::runtime::Handle;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::Request;

use super::split_inputs::AFTER_CUTOFF;
use super::{resolve_gen, split_stable_logs_with, SplitRequest, StableReshardOutput};
use crate::analyzer::{analyze_batch_streams, body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::harness::{
    embedded_backend_request, fit_calibration, serve_node, test_embedding, unit_vectors,
    StatesHealth,
};
use crate::node::{NodeConfig, NodeServiceImpl};
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::wal::wal_record;
use crate::pb::{AddDocumentsRequest, AddVectorsRequest, FlushRequest};
use crate::replication::{
    catch_up_children_once, encode_stable_keys, initialize_live_reshard, LiveChild,
    LiveReshardState, LiveSource, STABLE_KEYS_METADATA,
};

mod unsealed_rows;

const DIM: usize = 8;

struct Scratch(PathBuf);

impl Scratch {
    fn new(test: &str) -> Self {
        let name = format!("reshard-baseline-tail-{test}-{}", std::process::id());
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn config(index_path: PathBuf, slot_offset: u64) -> NodeConfig {
    NodeConfig {
        index_path: Some(index_path),
        slot_offset,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        wal: true,
        wal_buckets: 8,
        vector_embedding: test_embedding(DIM),
        ..Default::default()
    }
}

/// `payload` as the one item of a stream that names `row`'s stable key.
fn keyed<T>(payload: T, row: usize) -> Request<tokio_stream::Iter<std::array::IntoIter<T, 1>>> {
    let mut request = Request::new(tokio_stream::iter([payload]));
    let keys = encode_stable_keys(&[format!("case-{row}").into_bytes()]).unwrap();
    let keys = MetadataValue::from_bytes(&keys);
    request
        .metadata_mut()
        .insert_bin(STABLE_KEYS_METADATA, keys);
    request
}

/// A source shard that logs its rows, and a client that writes to it.
#[derive(Clone)]
struct Source {
    addr: String,
    generation: PathBuf,
    client: NodeServiceClient<Channel>,
}

impl Source {
    async fn start(scratch: &Scratch) -> Self {
        let mut source = Self::open(scratch).await;
        let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
        let backend = embedded_backend_request(DIM, 4, &shift, &scale);
        let configured = source.client.configure_vector_backend(backend).await;
        configured.unwrap();
        source
    }

    /// The shard as its files are now.
    async fn open(scratch: &Scratch) -> Self {
        let index = scratch.0.join("source.tv");
        let node = NodeServiceImpl::open(config(index.clone(), 0), None).unwrap();
        let (addr, _server) = serve_node(node).await;
        let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let generation = resolve_gen(&crate::wal::wal_dir(&index)).unwrap();
        Self {
            addr,
            generation,
            client,
        }
    }

    async fn add_document(&mut self, row: usize, text: String) {
        let document = AddDocumentsRequest {
            text,
            analysis: Some(body_spec()),
            open_from: self.client.health_now().await.waits_for_vector,
            ..Default::default()
        };
        let document = keyed(document, row);
        self.client.add_documents(document).await.unwrap();
    }

    async fn add_vector(&mut self, row: usize) {
        let vector = AddVectorsRequest {
            vectors: unit_vectors(1, DIM, row as u64),
            dim: DIM as u32,
            embedding_model: crate::harness::TEST_MODEL.into(),
            ..Default::default()
        };
        let vector = crate::harness::beside(&self.client, keyed(vector, row)).await;
        self.client.add_vectors(vector).await.unwrap();
    }

    /// Write `rows`, each a document and its vector, and have them on disk.
    async fn write(&mut self, rows: std::ops::Range<usize>) {
        for row in rows {
            self.add_document(row, format!("document {row}")).await;
            self.add_vector(row).await;
        }
        self.client.flush(FlushRequest {}).await.unwrap();
    }

    /// Cut a baseline of two children. `after_cutoff` runs once the split
    /// has its cutoff and before it has read the rows.
    async fn baseline(
        &self,
        scratch: &Scratch,
        after_cutoff: impl FnOnce() + Send + 'static,
    ) -> Result<StableReshardOutput, String> {
        let generation = self.generation.clone();
        let (children, runtime) = (scratch.0.join("children"), Handle::current());
        tokio::task::spawn_blocking(move || {
            AFTER_CUTOFF.set(Some(Box::new(after_cutoff)));
            let gens = [generation];
            let request = SplitRequest::new(&gens, 2, &children)
                .slot_base(10_000)
                .slot_stride(10_000);
            split_stable_logs_with(&request, &mut |documents| {
                let analyzed = analyze_batch_streams(NATIVE_ANALYSIS_BACKEND, documents, 1);
                runtime
                    .block_on(analyzed)
                    .map_err(|error| error.to_string())
            })
        })
        .await
        .unwrap()
    }

    /// A baseline that row 3 is written beside.
    async fn baseline_while_writing(&self, scratch: &Scratch) -> StableReshardOutput {
        let (mut source, runtime) = (self.clone(), Handle::current());
        let write = move || runtime.block_on(source.write(3..4));
        self.baseline(scratch, write).await.unwrap()
    }

    /// Serve the children of `baseline` and start the live tail into them.
    async fn live_tail(&self, baseline: &StableReshardOutput) -> LiveReshardState {
        let mut children = Vec::new();
        for image in &baseline.images.children {
            let config = config(image.vector_path.clone(), image.slot_offset);
            let node = NodeServiceImpl::open(config, None).unwrap();
            let (addr, _server) = serve_node(node).await;
            children.push(LiveChild {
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
            addr: self.addr.clone(),
            hash_lo: 0,
            hash_hi: u64::MAX,
            cutoff: baseline.source_cutoffs[0].clone(),
        };
        initialize_live_reshard(source, 1, 2, children)
            .await
            .unwrap()
    }
}

fn rows_in(baseline: &StableReshardOutput) -> u64 {
    let children = baseline.images.children.iter();
    children.map(|child| child.num_vectors).sum()
}

#[tokio::test]
async fn a_row_written_while_the_baseline_is_cut_is_not_in_the_tail_as_well() {
    let scratch = Scratch::new("cutoff");
    let mut source = Source::start(&scratch).await;
    source.write(0..3).await;
    let baseline = source.baseline_while_writing(&scratch).await;

    let cutoff = baseline.source_cutoffs[0].high_watermark;
    let tail = crate::wal::read_clocked_records(&source.generation, cutoff).unwrap();
    let in_tail = tail
        .iter()
        .filter(|record| matches!(record.op, Some(wal_record::Op::AddVectors(_))))
        .count() as u64;
    let in_baseline = rows_in(&baseline);
    assert_eq!(
        in_baseline + in_tail,
        4,
        "the source has 4 rows; the baseline holds {in_baseline} and the tail after it {in_tail}"
    );
}

#[tokio::test]
async fn a_row_written_while_the_baseline_is_cut_does_not_stop_the_live_tail() {
    let scratch = Scratch::new("tail");
    let mut source = Source::start(&scratch).await;
    source.write(0..3).await;
    let baseline = source.baseline_while_writing(&scratch).await;
    let state = source.live_tail(&baseline).await;
    let first = catch_up_children_once(&state).await;
    let retried = catch_up_children_once(&state).await;
    let refused: Vec<String> = [first, retried]
        .into_iter()
        .filter_map(Result::err)
        .collect();
    assert!(refused.is_empty(), "the tail and its retry: {refused:#?}");
}
