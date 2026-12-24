//! Time `ExpandParents` on one node. Each shard part keeps the rows of
//! every lineage parent, so a request costs about the rows it lists, not
//! the rows the shard stores. A sealed part builds that index on the
//! first request that reaches it; the first request is reported apart.
//!
//! Usage: `expand_parents_walk [--rows=N] [--chunks=N] [--repeat=N] [--heap]`
//!
//! Starts an in-process node with no vectors, ingests `rows` documents
//! whose lineage puts `chunks` consecutive rows under one parent and
//! seals them with a flush into a shard under the system temp dir
//! (`--heap` keeps every row in memory instead, as a node with no index
//! path does). It then times requests for 1, 10, 100, 1,000 and 10,000
//! parents spread over the shard and prints the median and worst latency
//! of each size. Run it in release.
use std::time::{Duration, Instant};

use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{AddDocumentsRequest, DocLineage, ExpandParentsRequest, FlushRequest};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

fn flag(name: &str, default: u64) -> Result<u64, String> {
    let prefix = format!("--{name}=");
    match std::env::args().find_map(|arg| arg.strip_prefix(&prefix).map(str::to_string)) {
        None => Ok(default),
        Some(value) => value.parse().map_err(|e| format!("--{name}={value}: {e}")),
    }
}

async fn ingest(client: &mut NodeServiceClient<tonic::transport::Channel>, rows: u64, chunks: u64) {
    let (tx, rx) = mpsc::channel(1024);
    let feeder = tokio::spawn(async move {
        for row in 0..rows {
            let parent = row / chunks;
            let request = AddDocumentsRequest {
                text: format!("chunk {row} of document {parent}"),
                analysis: Some(body_spec()),
                lineage: Some(DocLineage {
                    parent_id: parent,
                    group_id: 0,
                    span_start: ((row % chunks) * 100) as u32,
                    span_end: ((row % chunks) * 100 + 99) as u32,
                }),
                ..Default::default()
            };
            if tx.send(request).await.is_err() {
                return;
            }
        }
    });
    client
        .add_documents(ReceiverStream::new(rx))
        .await
        .expect("ingest");
    feeder.await.expect("feeder");
    client.flush(FlushRequest {}).await.expect("flush");
}

fn summary(mut samples: Vec<Duration>) -> (Duration, Duration) {
    samples.sort_unstable();
    (samples[samples.len() / 2], samples[samples.len() - 1])
}

#[tokio::main]
async fn main() -> Result<(), String> {
    let rows = flag("rows", 1_000_000)?;
    let chunks = flag("chunks", 10)?.max(1);
    let repeat = flag("repeat", 9)?.max(1);
    let heap = std::env::args().any(|arg| arg == "--heap");
    let dir = std::env::temp_dir().join(format!("expand-parents-walk-{}", std::process::id()));
    let index_path = if heap {
        None
    } else {
        std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        Some(dir.join("shard.tv"))
    };
    let (address, _server) = pipestream_search::harness::start_empty_node(NodeConfig {
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        index_path,
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(address)
        .await
        .map_err(|e| e.to_string())?;
    let t0 = Instant::now();
    ingest(&mut client, rows, chunks).await;
    println!(
        "ingested and sealed {rows} rows, {chunks} per parent, in {:?}",
        t0.elapsed()
    );
    let parents_total = rows.div_ceil(chunks);
    let first = Instant::now();
    expand(&mut client, vec![0], chunks).await?;
    println!(
        "first request (builds a sealed part's index): {:?}",
        first.elapsed()
    );
    for asked in [1u64, 10, 100, 1_000, 10_000] {
        let asked = asked.min(parents_total);
        let stride = (parents_total / asked).max(1);
        let parent_ids: Vec<u64> = (0..asked).map(|i| i * stride).collect();
        let mut samples = Vec::new();
        let mut listed = 0;
        for _ in 0..repeat {
            let t = Instant::now();
            listed = expand(&mut client, parent_ids.clone(), chunks).await?;
            samples.push(t.elapsed());
        }
        let (median, worst) = summary(samples);
        println!("parents={asked:>6} rows_listed={listed:>7} median={median:?} worst={worst:?}");
    }
    if !heap {
        std::fs::remove_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    Ok(())
}

/// One request; returns the rows listed.
async fn expand(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    parent_ids: Vec<u64>,
    chunks: u64,
) -> Result<usize, String> {
    let reply = client
        .expand_parents(ExpandParentsRequest {
            parent_ids,
            max_rows_per_parent: chunks as u32,
            ..Default::default()
        })
        .await
        .map_err(|e| e.to_string())?
        .into_inner();
    Ok(reply.parents.iter().map(|p| p.rows.len()).sum())
}
