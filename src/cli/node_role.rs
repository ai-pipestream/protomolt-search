//! The node role: one `NodeService` listener per configured shard.

use std::net::SocketAddr;
use std::sync::Arc;

use pipestream_search::config::{Config, ShardConfig};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::node_agent::{
    restore_fences, wait_for_a_lease, wait_for_the_plan, ServedShard,
};
use tokio::net::TcpListener;

use super::demo::load_demo_index;
use super::raft_member::RaftSurfaces;
use super::transport::{serving_server, spawn_listener};
use super::{Startup, TaskHandle};

/// The shards this process serves from its own configuration.
#[derive(Default)]
pub(super) struct NodeShards {
    /// Every configured shard's service, in configuration order.
    pub(super) services: Vec<NodeServiceImpl>,
    /// The shards a membership agent reports, each under its collection.
    pub(super) served: Vec<(String, ServedShard)>,
}

/// The node configuration of one configured shard.
fn shard_node_config(startup: &Startup<'_>, shard: &ShardConfig) -> NodeConfig {
    let cfg = startup.cfg;
    NodeConfig {
        max_k: cfg.max_k,
        collection: shard.collection.clone(),
        udp_hmac_key: cfg.udp_hmac_key.clone(),
        vector_mmap: cfg.vector_mmap,
        scan_memory: startup.scan_memory.clone(),
        write_memory: startup.write_memory.clone(),
        keepalive: cfg.keepalive,
        seal_tail_docs: cfg.seal_tail_docs,
        vector_backend: shard.vector_backend.clone(),
        vector_field: shard.vector_field.clone(),
        vector_embedding: Some(shard.vector_embedding.clone()),
        slot_offset: shard.slot_offset,
        slot_limit: shard.slot_limit,
        chunk_blocks: cfg.chunk_blocks,
        share_floors: cfg.share_floors,
        block_max: cfg.block_max,
        segment_pruning: cfg.segment_pruning,
        coalesce: cfg.coalesce,
        scan_parallel: cfg.scan_parallel,
        rerank_parallel: cfg.rerank_parallel,
        stream_backlog: cfg.stream_backlog.clone(),
        floor_delta: cfg.floor_delta,
        floor_warmup_chunks: cfg.floor_warmup_chunks,
        floor_min_interval_ms: cfg.floor_min_interval_ms,
        bit_width: cfg.bit_width,
        index_path: shard.index_path.clone(),
        analysis_addr: shard.analysis_addr.clone(),
        bm25_fields: cfg.bm25_fields.clone(),
        facet_fields: cfg.facet_fields.clone(),
        numeric_fields: cfg.numeric_fields.clone(),
        map_facet_fields: cfg.map_facet_fields.clone(),
        map_numeric_fields: cfg.map_numeric_fields.clone(),
        map_integer_fields: cfg.map_integer_fields.clone(),
        map_unsigned_integer_fields: cfg.map_unsigned_integer_fields.clone(),
        integer_fields: cfg.integer_fields.clone(),
        unsigned_integer_fields: cfg.unsigned_integer_fields.clone(),
        placement_column: cfg.placement_column.clone(),
        placement_leaf: cfg.placement_leaf,
        placement_tree: cfg.placement_tree.clone(),
        derived: cfg.derived.clone(),
        geo_fields: cfg.geo_fields.clone(),
        wal: shard.wal,
        wal_buckets: shard.wal_buckets,
        vocab: shard.vocab,
        vocab_window_docs: cfg.vocab_window_docs,
        vocab_top_k: cfg.vocab_top_k,
        position_fields: cfg.position_fields.clone(),
        bigram_fields: cfg.bigram_fields.clone(),
        sentence_fields: cfg.sentence_fields.clone(),
        turbo_handshake: startup.turbo_handshake.clone(),
        matryoshka_prefix_dims: cfg
            .turbo_matryoshka_dims
            .iter()
            .map(|&d| d as u32)
            .collect(),
        matryoshka_active_dim: cfg.turbo_matryoshka_active_dim.map(|d| d as u32),
        vocab_kserve_endpoint: cfg.turbo_vocab_endpoint.clone(),
    }
}

/// Open one shard's service over its demo corpus or its stored state.
fn open_shard_node(
    startup: &Startup<'_>,
    shard: &ShardConfig,
) -> Result<NodeServiceImpl, Box<dyn std::error::Error>> {
    let cfg = startup.cfg;
    let node_config = shard_node_config(startup, shard);
    let mut node = if let Some(demo) = shard.demo {
        let index = load_demo_index(demo, &shard.vector_backend)?;
        NodeServiceImpl::new(Some(index), node_config)
            .with_phrase_index(startup.phrase_index.clone())
    } else {
        NodeServiceImpl::open(node_config, startup.phrase_index.clone())?
    }
    .with_flush_notify(Arc::clone(&startup.flush_notify));
    if let Some(ref nlp_spec) = cfg.turbo_nlp_columns {
        node = node.with_nlp_columns(nlp_spec.clone());
    }
    node.check_declared_vector_field()?;
    node.check_slot_limit()?;
    Ok(node)
}

fn shard_id(shard: &ShardConfig) -> String {
    let stated = shard.shard_id.clone();
    stated.unwrap_or_else(|| format!("slot-{}", shard.slot_offset))
}

/// The shard as a membership agent reports it, under the advertised host
/// and the listener's bound port.
fn served_shard(
    cfg: &Config,
    shard: &ShardConfig,
    node: &NodeServiceImpl,
    host: &str,
    addr: SocketAddr,
) -> (String, ServedShard) {
    let scheme = if cfg.tls.is_some() { "https" } else { "http" };
    (
        shard.collection.clone(),
        ServedShard::configured(
            shard_id(shard),
            node.clone(),
            format!("{scheme}://{host}:{}", addr.port()),
            shard.hash_range,
        ),
    )
}

/// Open one configured shard and serve it on its own listener.
pub(super) async fn serve_shard(
    startup: &Startup<'_>,
    raft: &RaftSurfaces,
    shard: &ShardConfig,
    shards: &mut NodeShards,
    handles: &mut Vec<TaskHandle>,
) -> Result<(), Box<dyn std::error::Error>> {
    let cfg = startup.cfg;
    let node = open_shard_node(startup, shard)?;
    let node = match &cfg.principals {
        Some(principals) => node.with_principals(principals.clone()),
        None => node,
    };
    if let Some(membership) = &cfg.membership {
        let (data_dir, shard_id) = (&membership.data_dir, shard_id(shard));
        restore_fences(data_dir, &shard.collection, &shard_id, &node);
        wait_for_a_lease(&shard_id, shard.hash_range, &node);
        wait_for_the_plan(&shard_id, shard.hash_range, &node);
        if let Some(reason) = node.ingest_fence() {
            eprintln!("shard {shard_id:?}: ingest refused: {reason}");
        }
    }
    let listener = TcpListener::bind(shard.listen).await?;
    let addr: SocketAddr = listener.local_addr()?;
    // The UDP stream-signal lane shares the gRPC listener's host:port.
    node.spawn_floor_listener(addr);
    node.spawn_row_restoration();
    node.spawn_log_healing();
    shards.services.push(node.clone());
    eprintln!("NodeService listening on {addr}");
    if let Some((host, _)) = &startup.advertise {
        shards
            .served
            .push(served_shard(cfg, shard, &node, host, addr));
    }
    let max = cfg.max_message_bytes;
    let diagnostics = node.diagnostics_server(max);
    let node_base = serving_server(cfg, true)?
        .add_service(NodeServiceImpl::into_server(node, max))
        .add_service(diagnostics);
    let node_server = raft.on_node_listener(node_base);
    handles.push(spawn_listener(node_server, listener, &startup.shutdown_rx));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the clients of one shard leave unread counts for all of them.
    #[test]
    fn the_shards_of_a_process_share_one_budget_for_unread_results() {
        let args = [
            "--role=node",
            "--demo-vectors=10",
            "--vector-field=vector",
            "--vector-embedding-model=test-model",
            "--vector-embedding-dims=128",
            "--vector-embedding-similarity=dot_product",
            "--vector-embedding-normalize=false",
            "--allow-plaintext",
            "--stream-backlog-mib=7",
        ];
        let args: Vec<String> = args.iter().map(ToString::to_string).collect();
        let cfg = pipestream_search::config::parse(&args).unwrap();
        let startup = Startup {
            cfg: &cfg,
            phrase_index: None,
            turbo_handshake: None,
            shutdown_rx: tokio::sync::watch::channel(false).1,
            advertise: None,
            flush_notify: Arc::default(),
            scan_memory: Default::default(),
            write_memory: Default::default(),
        };
        let of_shard = || shard_node_config(&startup, &cfg.shards[0]).stream_backlog;
        assert_eq!(of_shard().limit(), 7 * 1024 * 1024);
        assert!(of_shard() == of_shard() && of_shard() == cfg.stream_backlog);
        assert!(of_shard() != Default::default());
    }
}
