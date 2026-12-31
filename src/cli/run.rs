//! The serving process: start every configured role, then wait for
//! shutdown.

use std::path::Path;
use std::sync::Arc;

use pipestream_search::config::{Config, Role};
use pipestream_search::harness;
use pipestream_search::node::{LastFlush, NodeServiceImpl, WriteMemory};
use pipestream_search::node_agent::NodeAgent;
use pipestream_search::open_files::needed_by_logs;
use pipestream_search::pb::search_service_client::SearchServiceClient;
use pipestream_search::pb::SearchRequest;
use pipestream_search::phrases::PhraseIndex;
use pipestream_search::vector::ScanMemory;

use super::raft_member::RaftSurfaces;
use super::{listeners, membership, node_role, transport, turbo, Startup, TaskHandle};

/// Serve the configured roles until SIGINT or SIGTERM, then flush.
pub(crate) async fn run(cfg: Config) -> Result<(), Box<dyn std::error::Error>> {
    // Before anything is opened or spawned: no panic of this process unwinds.
    pipestream_search::fail_stop::install();
    pipestream_search::open_files::raise_and_report(files_of_logs(&cfg));
    // Before any listener accepts, the node registers, or a configured
    // shard is served: in the layout from before collection roots the
    // retired markers that decide which configured shards serve are not
    // read, and the placed shards stay closed.
    if let Some(membership) = &cfg.membership {
        pipestream_search::node_agent::check_data_dir_layout(&membership.data_dir)?;
    }
    if matches!(cfg.role, Role::Node | Role::Both) {
        pipestream_search::node::refuse_unnamed_logs(&cfg.shards)?;
    }
    pipestream_search::security::install_client_tls(cfg.client_tls.clone());
    pipestream_search::security::install_client_bearer_token(cfg.turbo_bearer_token.clone());
    let turbo_handshake = turbo::startup_handshake(&cfg);
    turbo::verify_remote_endpoints(&cfg, turbo_handshake.as_ref()).await?;
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        transport::shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    });

    let mut handles: Vec<TaskHandle> = Vec::new();
    // A Raft member starts from its existing durable state before any
    // listener that routes on its committed map.
    let mut raft = RaftSurfaces::start(&cfg).await?;
    let advertise = match &cfg.membership {
        Some(membership) => Some(membership::resolve_advertise(&cfg, membership)?),
        None => None,
    };
    let startup = Startup {
        cfg: &cfg,
        phrase_index: load_phrase_index(&cfg)?,
        turbo_handshake,
        shutdown_rx,
        advertise,
        flush_notify: Arc::new(tokio::sync::Notify::new()),
        scan_memory: cfg
            .scan_memory_bytes
            .map_or_else(ScanMemory::default, ScanMemory::with_limit),
        write_memory: cfg
            .write_memory_bytes
            .map_or_else(WriteMemory::default, WriteMemory::with_limit),
    };

    let mut shards = node_role::NodeShards::default();
    if matches!(cfg.role, Role::Node | Role::Both) {
        for shard in &cfg.shards {
            node_role::serve_shard(&startup, &raft, shard, &mut shards, &mut handles).await?;
        }
        if cfg.vector_mmap {
            eprintln!("{}", startup.scan_memory.startup_report());
        }
    }
    let agents = membership::start_agents(&startup, shards.served, &mut handles)?;
    listeners::serve_metrics(&startup, &raft, &shards.services, &mut handles).await?;
    if cfg.relay {
        listeners::serve_relay(&startup, &raft, &mut handles).await?;
    } else if matches!(cfg.role, Role::Coordinator | Role::Both) {
        listeners::serve_coordinator(&startup, &raft, &shards.services, &mut handles).await?;
    }
    // The listeners own their copies now; releasing these lets the
    // member shut down on its last handle once they drain.
    raft.release_listener_handles();

    if cfg.demo_query {
        demo_query(&cfg).await?;
    }
    raft.spawn_member_shutdown(&startup.shutdown_rx, &mut handles);

    for handle in handles {
        handle.await??;
    }
    end_process(&cfg, shards.services, &agents).await
}

/// The files the logs of the configured shards may hold open.
fn files_of_logs(cfg: &Config) -> u64 {
    let serves = matches!(cfg.role, Role::Node | Role::Both);
    let logs = cfg.shards.iter().filter(|shard| serves && shard.wal);
    needed_by_logs(logs.map(|shard| shard.wal_buckets))
}

/// The last flush of every shard, once no agent places or removes one any
/// more, and the end of the process.
async fn end_process(cfg: &Config, mut nodes: Vec<NodeServiceImpl>, agents: &[NodeAgent]) -> ! {
    nodes.extend(agents.iter().flat_map(NodeAgent::placed_nodes));
    let is_kept = flush_on_shutdown(cfg, &nodes).await;
    // The last flush holds every write off for good. A compaction that is
    // still running would wait at its cutover, and the runtime for it. The
    // next start finds it as after a crash.
    std::process::exit(i32::from(!is_kept))
}

/// The phrase vocabulary of `--phrase-glossary`, announced on stderr.
fn load_phrase_index(cfg: &Config) -> Result<Option<Arc<PhraseIndex>>, Box<dyn std::error::Error>> {
    let phrase_index = cfg
        .phrase_glossary
        .as_ref()
        .map(|path| {
            PhraseIndex::load_tsv(
                path,
                cfg.phrase_field.clone(),
                cfg.entity_map_field.clone(),
                cfg.phrase_ignore_case,
                cfg.phrase_ner,
            )
            .map(Arc::new)
        })
        .transpose()?;
    if let Some(index) = &phrase_index {
        eprintln!(
            "phrase vocabulary: field {:?}, fingerprint {:016x}, entity map {:?}, NER {}",
            index.phrase_field(),
            index.fingerprint(),
            index.entity_map_field(),
            index.include_ner()
        );
    }
    Ok(phrase_index)
}

/// `--demo-query`: one self-issued search against the coordinator listener.
async fn demo_query(cfg: &Config) -> Result<(), Box<dyn std::error::Error>> {
    let query = harness::unit_vectors(1, cfg.query_dim, 0x0E0E_0001);
    let endpoint = format!("http://127.0.0.1:{}", cfg.coord_listen.port());
    let mut client = SearchServiceClient::connect(endpoint)
        .await?
        .max_decoding_message_size(cfg.max_message_bytes)
        .max_encoding_message_size(cfg.max_message_bytes);
    let field = cfg
        .shards
        .first()
        .map(|shard| shard.vector_field.clone())
        .or_else(|| cfg.vector_field.clone())
        .ok_or("--demo-query needs a vector field name (--vector-field)")?;
    // The demo query comes from the generator that made the demo corpus, so
    // it is of the model the shards declare.
    let embedding_model = cfg
        .shards
        .first()
        .map(|shard| shard.vector_embedding.model.clone())
        .or_else(|| cfg.vector_embedding.as_ref().map(|e| e.model.clone()))
        .ok_or("--demo-query needs the shards' embedding (--vector-embedding-model)")?;
    let response = client
        .search(SearchRequest {
            field,
            embedding_model,
            collection: String::new(),
            request_id: String::new(),
            k: 10,
            vector: query,
            collapse_parents: false,
            geo_filters: Vec::new(),
            filter: String::new(),
            enumerate_max_rows: None,
            patience_saturation_ppm: None,
            patience_hops: None,
            floor_prune: None,
            floor_greediness_ppm: None,
            floor_clamp_min: None,
            share_first_lambda: None,
            share_first_spare: None,
            shard_beam_multiple: None,
            widen_alone: false,
            floor_prune_mode: pipestream_search::pb::FloorPruneMode::Unspecified as i32,
            seed_depth_percent: None,
            max_opportunistic_hops: None,
            include_rerank_candidate: false,
            allow_partial_results: None,
            shard_timeout_ms: None,
            query_timeout_ms: None,
            include_shard_stats: false,
            filter_strategy: 0,
            enumerate_all: false,
            staged_selection: false,
        })
        .await?
        .into_inner();
    println!(
        "demo search ({}): {}, top {} hits",
        response.request_id,
        response.status().as_str_name(),
        response.hits.len()
    );
    for issue in &response.issues {
        println!(
            "  issue: {} in {} {}",
            issue.reason().as_str_name(),
            issue.stage().as_str_name(),
            issue.target
        );
    }
    for hit in &response.hits {
        println!("  id={:<8} score={:.6}", hit.vector_id, hit.score);
    }
    Ok(())
}

/// Flush every shard when `--save-on-shutdown` is set, then seal the
/// vocabulary windows. False if the next start lacks rows that the shards
/// have now, which the process says with its exit code too.
async fn flush_on_shutdown(cfg: &Config, node_services: &[NodeServiceImpl]) -> bool {
    let mut is_kept = true;
    for node in node_services {
        if cfg.save_on_shutdown {
            let flush = node.flush_before_exit().await;
            is_kept &= report_last_flush(node, &flush);
            // Dropped, it lets writes in again, and a connection to a placed
            // shard can outlive this function by a moment.
            std::mem::forget(flush);
        } else {
            is_kept &= report_unsaved(node);
        }
    }
    // Vocabulary windows seal on shutdown too, independent of the index
    // flush (analytics, not a ledger — an empty window writes nothing).
    for node in node_services {
        node.snapshot_vocab_on_shutdown();
    }
    is_kept
}

/// Without a last flush the rows since the one before are lost. True if there are none.
fn report_unsaved(node: &NodeServiceImpl) -> bool {
    let lost = node.rows_a_stop_loses();
    if lost.rows > 0 {
        let path = node.config().index_path.as_deref().unwrap_or(Path::new(""));
        eprintln!(
            "shutdown: ROWS LOST: {lost} in {}, written since the last flush, because \
             save_on_shutdown is off. {}",
            path.display(),
            lost.advice()
        );
    }
    lost.rows == 0
}

/// True if the next start has every row.
fn report_last_flush(node: &NodeServiceImpl, last: &LastFlush) -> bool {
    let path = node.config().index_path.as_deref().unwrap_or(Path::new(""));
    let (path, rows) = (path.display(), last.unsealed);
    match &last.flushed {
        Ok(flushed) if flushed.written => {
            eprintln!(
                "shutdown: flushed {} vectors to {path}",
                flushed.num_vectors
            )
        }
        Ok(_) => {}
        Err(e) => eprintln!("shutdown: the flush of {path} failed: {}", e.message()),
    }
    let failed = last.flushed.is_err();
    match &last.kept {
        Ok(()) if rows == 0 && !failed => {}
        Ok(()) if failed => eprintln!(
            "shutdown: the log keeps for the next start what was written to {path} since the \
             flush before"
        ),
        Ok(()) => eprintln!(
            "shutdown: the log keeps {rows} rows of {path} for the next start, because the last \
             of them has a document and no vector yet"
        ),
        Err(why) if last.lost.rows == 0 => eprintln!(
            "shutdown: ROWS LOST: no row that was added to {path}, but deletes and updates since \
             the flush before can be lost: {why}. Look at them after the start"
        ),
        Err(why) => eprintln!(
            "shutdown: ROWS LOST: {} in {path}, with the deletes and updates since the flush \
             before: {why}. {}",
            last.lost,
            last.lost.advice()
        ),
    }
    last.kept.is_ok()
}
