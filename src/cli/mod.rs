//! Process wiring of the `pipestream-search` binary: the serving roles
//! and the operator subcommands, one focused module each.

mod backend;
mod collections;
mod corpus;
mod corpus_tasks;
mod demo;
mod listeners;
mod membership;
mod node_role;
mod raft_member;
mod raft_ops;
mod record_embedding;
mod run;
mod transport;
mod turbo;

use std::sync::Arc;

use pipestream_search::config::Config;
use pipestream_search::phrases::PhraseIndex;

pub(crate) use backend::configure_backend;
pub(crate) use raft_ops::{raft_operator_cli, raft_prepare};
pub(crate) use record_embedding::record_embedding_command;
pub(crate) use run::run;

/// `set-slot-limit --data-dir=DIR --shard=ID --slot-limit=N`: give a
/// placed shard that states no slot limit one, with the node agent
/// stopped.
pub(crate) fn set_slot_limit(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let (mut data_dir, mut collection, mut shard, mut limit) = (None, None, None, None);
    for arg in args {
        let (key, value) = arg
            .split_once('=')
            .ok_or_else(|| format!("set-slot-limit takes --key=value arguments, not {arg:?}"))?;
        match key {
            "--data-dir" => data_dir = Some(std::path::PathBuf::from(value)),
            "--collection" => collection = Some(value.to_string()),
            "--shard" => shard = Some(value.to_string()),
            "--slot-limit" => {
                limit = Some(
                    value
                        .parse::<u64>()
                        .map_err(|e| format!("--slot-limit={value}: {e}"))?,
                )
            }
            other => return Err(format!("set-slot-limit has no argument {other}").into()),
        }
    }
    let usage = "usage: set-slot-limit --data-dir=DIR --collection=NAME --shard=ID \
                 --slot-limit=N (--collection= for the unnamed collection)";
    let (Some(data_dir), Some(collection), Some(shard), Some(limit)) =
        (data_dir, collection, shard, limit)
    else {
        return Err(usage.into());
    };
    let placed = pipestream_search::node_agent::set_placed_slot_limit(
        &data_dir,
        &collection,
        &shard,
        limit,
    )?;
    println!(
        "placed shard {:?}: ids {}..{limit}; the next start checks the ids it holds",
        placed.shard_id, placed.slot_offset
    );
    Ok(())
}

/// `give-up-copy --data-dir=DIR --collection=NAME --shard=ID`: state that the
/// files of a placed copy are lost, so that another copy takes its place. The
/// node can be running.
pub(crate) fn give_up_copy(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let (mut data_dir, mut collection, mut shard) = (None, None, None);
    for arg in args {
        match arg.split_once('=') {
            Some(("--data-dir", value)) => data_dir = Some(std::path::PathBuf::from(value)),
            Some(("--collection", value)) => collection = Some(value),
            Some(("--shard", value)) => shard = Some(value),
            _ => return Err(format!("give-up-copy has no argument {arg:?}").into()),
        }
    }
    let (Some(data_dir), Some(collection), Some(shard)) = (data_dir, collection, shard) else {
        return Err(
            "usage: give-up-copy --data-dir=DIR --collection=NAME --shard=ID (--collection= for \
             the unnamed collection)"
                .into(),
        );
    };
    pipestream_search::node_agent::give_up_copy(&data_dir, collection, shard)?;
    println!(
        "the copy of shard {shard:?} is given up; its node says so with its next report, and \
         the furthest ready copy in its log takes its place. How many records are given up is \
         not known here: the plan's forced_promotions entry for the shard states it (or that it \
         is unknown) once a copy has taken over; with no copy in its log the shard waits, and \
         refused_actions names it"
    );
    Ok(())
}

/// A background task of the process; `run` joins every one before exit.
type TaskHandle = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// What the listeners and background tasks of one process start share.
struct Startup<'a> {
    cfg: &'a Config,
    /// The phrase vocabulary every node and coordinator analyzes with.
    phrase_index: Option<Arc<PhraseIndex>>,
    /// The index-generation handshake pinned by `--turbo-model-sha256`.
    turbo_handshake: Option<turbo_client::IndexGenerationHandshake>,
    /// Raised once by SIGINT or SIGTERM.
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
    /// The `(host, port)` a registered node advertises.
    advertise: Option<(String, u16)>,
    /// Woken by every configured shard's flush.
    flush_notify: Arc<tokio::sync::Notify>,
    /// Memory for keeping sealed vectors ready to scan, one limit for every
    /// shard this process serves.
    scan_memory: pipestream_search::vector::ScanMemory,
    /// Memory for rows in no segment yet, one limit for the same shards.
    write_memory: pipestream_search::node::WriteMemory,
}
