//! Start one node of a test fleet and load it: an optional vector backend,
//! its documents, then its vectors (so document ids and vector slots align).

use pipestream_search::harness::start_empty_node;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::http2::{dialed, Keepalive};
use pipestream_search::link::NodeLink;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, ConfigureVectorBackendRequest,
};
use tokio::task::JoinHandle;
use tonic::transport::Endpoint;

type NodeTask = JoinHandle<Result<(), tonic::transport::Error>>;

/// An abort-on-drop guard over a started node or mock-sidecar serving task.
/// Dropping it aborts the serving task, which requests cancellation: work
/// the server already handed to a blocking thread can still run while a
/// `TestDir` unlinks the shard directory, and that removal ignores errors.
pub struct ShardGuard(NodeTask);

impl From<NodeTask> for ShardGuard {
    fn from(handle: NodeTask) -> Self {
        Self(handle)
    }
}

impl std::ops::Deref for ShardGuard {
    type Target = NodeTask;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for ShardGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// One shard of a test fleet: its node configuration and what it holds.
pub struct ShardSpec {
    pub config: NodeConfig,
    pub backend: Option<ConfigureVectorBackendRequest>,
    pub docs: Vec<AddDocumentsRequest>,
    /// Row-major vectors of `dim` floats, one per document; empty for none.
    pub vectors: Vec<f32>,
    pub dim: u32,
}

/// Start the shard's node and load it, returning its address and abort guard.
pub async fn start_shard(spec: ShardSpec) -> (String, ShardGuard) {
    let (addr, handle) = start_empty_node(spec.config.clone()).await;
    load_shard(&addr, spec).await;
    (addr, ShardGuard(handle))
}

/// Load a node that is already serving at `addr` with what `spec` holds.
pub async fn load_shard(addr: &str, spec: ShardSpec) {
    let channel = Endpoint::from_shared(addr.to_string()).unwrap();
    let channel = dialed(channel, Keepalive::default().timeout).await;
    load_linked_shard(NodeLink::remote(channel.unwrap()), spec).await;
}

/// Load the node behind `link` with what `spec` holds.
pub async fn load_linked_shard(mut client: NodeLink, spec: ShardSpec) {
    if let Some(backend) = spec.backend {
        client.configure_vector_backend(backend).await.unwrap();
    }
    client
        .add_documents(tokio_stream::iter(spec.docs))
        .await
        .unwrap();
    if !spec.vectors.is_empty() {
        pipestream_search::harness::add_vectors(
            &client,
            tokio_stream::iter([AddVectorsRequest::vectors_only(
                spec.vectors,
                spec.dim,
                TEST_MODEL,
            )]),
        )
        .await
        .unwrap();
    }
}
