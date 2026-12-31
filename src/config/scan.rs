//! Scan execution, floor publication, request limits, and streaming options.

use crate::chunked::DEFAULT_CHUNK_BLOCKS;
use crate::coordinator::ResultMemory;
use crate::http2::{Keepalive, DEFAULT_KEEPALIVE_MS, DEFAULT_KEEPALIVE_TIMEOUT_MS};
use crate::node::{StreamBacklog, DEFAULT_STREAM_BACKLOG_BYTES};
use crate::{MAX_MESSAGE_BYTES, MAX_SEARCH_MESSAGE_BYTES};

use super::file::FileConfig;
use super::option::Options;

/// How a node scans: chunking, floor sharing, pruning, batching, parallelism.
pub(super) struct Scan {
    pub(super) chunk_blocks: usize,
    pub(super) share_floors: bool,
    pub(super) block_max: bool,
    pub(super) segment_pruning: bool,
    pub(super) shard_pruning: bool,
    pub(super) coalesce: bool,
    pub(super) scan_parallel: usize,
    pub(super) rerank_parallel: usize,
}

/// When floors go out, and how long a coordinator waits on a shard.
pub(super) struct Floors {
    pub(super) floor_delta: f32,
    pub(super) floor_warmup_chunks: u32,
    pub(super) floor_min_interval_ms: u64,
    pub(super) shard_timeout_ms: u32,
    pub(super) query_timeout_ms: u32,
    pub(super) version_check_timeout_ms: u32,
    pub(super) allow_partial_results: bool,
    pub(super) hedge_delay_ms: u64,
}

/// Request and message bounds, plus the startup demo query.
pub(super) struct Limits {
    pub(super) max_message_bytes: usize,
    pub(super) max_search_message_bytes: usize,
    pub(super) max_concurrent_streams: u32,
    pub(super) stream_backlog: StreamBacklog,
    pub(super) result_memory: ResultMemory,
    pub(super) keepalive: Keepalive,
    pub(super) max_k: u32,
    pub(super) signal_batch: u32,
    pub(super) max_rerank_bytes: u64,
    pub(super) demo_query: bool,
    pub(super) query_dim: usize,
    pub(super) save_on_shutdown: bool,
}

/// The streaming protocols and the relay surface.
pub(super) struct Stream {
    pub(super) stream_search: bool,
    pub(super) stream_hnsw: bool,
    pub(super) relay: bool,
    pub(super) bm25_stream: bool,
}

pub(super) fn resolve_scan(o: Options, file: &FileConfig) -> Result<Scan, String> {
    let rerank_parallel = o.value_or("rerank-parallel", file.rerank_parallel, 0)?;
    if rerank_parallel > crate::node::MAX_RERANK_PARALLEL {
        return Err(format!(
            "--rerank-parallel must be <= {}, got {rerank_parallel}",
            crate::node::MAX_RERANK_PARALLEL
        ));
    }
    Ok(Scan {
        chunk_blocks: o.value_or("chunk-blocks", file.chunk_blocks, DEFAULT_CHUNK_BLOCKS)?,
        share_floors: o.switch("floor-sharing", file.floor_sharing, true),
        block_max: o.switch("block-max", file.block_max, true),
        segment_pruning: o.switch("segment-pruning", file.segment_pruning, true),
        shard_pruning: o.switch("shard-pruning", file.shard_pruning, true),
        coalesce: o.switch("coalesce", file.coalesce, true),
        scan_parallel: o.value_or("scan-parallel", file.scan_parallel, 0)?,
        rerank_parallel,
    })
}

pub(super) fn resolve_floors(o: Options, file: &FileConfig) -> Result<Floors, String> {
    let floor_delta = o.value_or("floor-delta", file.floor_delta, 0.0f32)?;
    if !(floor_delta.is_finite() && floor_delta >= 0.0) {
        return Err(format!(
            "--floor-delta must be finite and >= 0, got {floor_delta}"
        ));
    }
    let safety = crate::coordinator::DEFAULT_SAFETY_TIMEOUT;
    Ok(Floors {
        floor_delta,
        floor_warmup_chunks: o.value_or("floor-warmup-chunks", file.floor_warmup_chunks, 0)?,
        floor_min_interval_ms: o.value_or(
            "floor-min-interval-ms",
            file.floor_min_interval_ms,
            0,
        )?,
        shard_timeout_ms: timeout(o, "shard-timeout-ms", file.shard_timeout_ms, safety)?,
        query_timeout_ms: timeout(o, "query-timeout-ms", file.query_timeout_ms, safety)?,
        version_check_timeout_ms: timeout(
            o,
            "version-check-timeout-ms",
            file.version_check_timeout_ms,
            crate::version_check::DEFAULT_VERSION_CHECK_TIMEOUT,
        )?,
        allow_partial_results: o.switch("allow-partial-results", file.allow_partial_results, true),
        hedge_delay_ms: o.value_or("hedge-delay-ms", file.hedge_delay_ms, 0)?,
    })
}

/// A timeout in milliseconds, within what a request may itself ask.
fn timeout(
    o: Options,
    flag: &str,
    file: Option<u32>,
    default: std::time::Duration,
) -> Result<u32, String> {
    let ms = o.value_or(flag, file, default.as_millis() as u32)?;
    let max = crate::coordinator::MAX_TIMEOUT_MS;
    if !(1..=max).contains(&ms) {
        return Err(format!("--{flag} must be 1 to {max}, got {ms}"));
    }
    Ok(ms)
}

/// A positive count; zero would refuse every request it bounds.
fn positive_u32(flag: &str, value: u32, why: &str) -> Result<u32, String> {
    if value == 0 {
        return Err(format!("--{flag} must be at least 1 ({why})"));
    }
    Ok(value)
}

/// A MiB count turned into bytes, refused when zero or when it overflows.
fn mib_to_bytes(flag: &str, mib: u64) -> Result<u64, String> {
    if mib == 0 {
        return Err(format!("--{flag} must be positive"));
    }
    mib.checked_mul(1024 * 1024)
        .ok_or_else(|| format!("--{flag} {mib} overflows bytes"))
}

/// The query ceiling in bytes. Unset, it is the default or the large
/// ceiling, whichever is smaller; set above the large ceiling it is refused.
fn search_message_bytes(mib: Option<usize>, max_message_bytes: usize) -> Result<usize, String> {
    let Some(mib) = mib else {
        return Ok(MAX_SEARCH_MESSAGE_BYTES.min(max_message_bytes));
    };
    let bytes = mib
        .checked_mul(1024 * 1024)
        .filter(|bytes| *bytes > 0)
        .ok_or_else(|| format!("--max-search-message-mib {mib} must be positive and fit bytes"))?;
    if bytes > max_message_bytes {
        return Err(format!(
            "--max-search-message-mib {mib} is above --max-message-mib ({max_message_bytes} \
             bytes), the ceiling of the calls that carry documents"
        ));
    }
    Ok(bytes)
}

/// Both times of the listeners' keepalive. Zero is refused: it would close
/// every connection, or ping without a pause.
fn resolve_keepalive(o: Options, file: &FileConfig) -> Result<Keepalive, String> {
    let positive = |flag: &str, file: Option<u32>, default: u32| {
        positive_u32(flag, o.value_or(flag, file, default)?, "milliseconds")
    };
    Ok(Keepalive::from_millis(
        positive(
            "http2-keepalive-ms",
            file.http2_keepalive_ms,
            DEFAULT_KEEPALIVE_MS,
        )?,
        positive(
            "http2-keepalive-timeout-ms",
            file.http2_keepalive_timeout_ms,
            DEFAULT_KEEPALIVE_TIMEOUT_MS,
        )?,
    ))
}

pub(super) fn resolve_limits(o: Options, file: &FileConfig, dim: usize) -> Result<Limits, String> {
    let max_message_bytes = match o.value::<usize>("max-message-mib", file.max_message_mib)? {
        Some(mib) => mib
            .checked_mul(1024 * 1024)
            .ok_or_else(|| format!("--max-message-mib {mib} overflows bytes"))?,
        None => MAX_MESSAGE_BYTES,
    };
    let max_search_message_bytes = search_message_bytes(
        o.value("max-search-message-mib", file.max_search_message_mib)?,
        max_message_bytes,
    )?;
    let max_concurrent_streams =
        match o.value("max-concurrent-streams", file.max_concurrent_streams)? {
            Some(n) => positive_u32("max-concurrent-streams", n, "0 would refuse every call")?,
            None => crate::DEFAULT_MAX_CONCURRENT_STREAMS,
        };
    let max_k = match o.value("max-k", file.max_k)? {
        Some(k) => positive_u32("max-k", k, "0 would refuse every query")?,
        None => crate::coordinator::DEFAULT_MAX_K,
    };
    let signal_batch = match o.value("signal-batch", file.signal_batch)? {
        Some(n) => positive_u32("signal-batch", n, "ids per rescore call")?,
        None => crate::coordinator::DEFAULT_SIGNAL_BATCH,
    };
    let max_rerank_bytes = match o.value("max-rerank-mib", file.max_rerank_mib)? {
        Some(mib) => mib_to_bytes("max-rerank-mib", mib)?,
        None => crate::coordinator::DEFAULT_MAX_RERANK_BYTES,
    };
    let stream_backlog = match o.value("stream-backlog-mib", file.stream_backlog_mib)? {
        Some(mib) => mib_to_bytes("stream-backlog-mib", mib)?,
        None => DEFAULT_STREAM_BACKLOG_BYTES,
    };
    let result_memory = match o.value("result-memory-mib", file.result_memory_mib)? {
        Some(mib) => mib_to_bytes("result-memory-mib", mib)?,
        None => crate::coordinator::DEFAULT_RESULT_MEMORY_BYTES,
    };
    Ok(Limits {
        max_message_bytes,
        max_search_message_bytes,
        max_concurrent_streams,
        stream_backlog: StreamBacklog::new(stream_backlog),
        result_memory: ResultMemory::new(result_memory),
        keepalive: resolve_keepalive(o, file)?,
        max_k,
        signal_batch,
        max_rerank_bytes,
        demo_query: o.switch_or_bare("demo-query", file.demo_query, false),
        query_dim: o.value_or("query-dim", file.query_dim, dim)?,
        save_on_shutdown: o.switch("save-on-shutdown", file.save_on_shutdown, true),
    })
}

pub(super) fn resolve_stream(o: Options, file: &FileConfig) -> Stream {
    Stream {
        stream_search: o.switch_or_bare(
            "stream-search",
            file.stream_search,
            crate::coordinator::STREAM_SEARCH_BY_DEFAULT,
        ),
        stream_hnsw: o.switch_or_bare(
            "stream-hnsw",
            file.stream_hnsw,
            crate::coordinator::STREAM_HNSW_BY_DEFAULT,
        ),
        relay: o.switch_or_bare("relay", file.relay, false),
        bm25_stream: o.switch_or_bare(
            "bm25-stream",
            file.bm25_stream,
            crate::coordinator::BM25_STREAM_BY_DEFAULT,
        ),
    }
}
