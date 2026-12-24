//! Time `ExpandParents` on one node: the shard walks every stored row's
//! lineage once per request, so its cost grows with the shard's rows and
//! barely with the number of parents asked for.
//!
//! Usage: `expand_parents_walk [--rows=N] [--chunks=N] [--repeat=N]`
//!
//! Starts an in-process node with no vectors, ingests `rows` documents
//! whose lineage puts `chunks` consecutive rows under one parent, seals
//! them with a flush, and then times requests for 1, 10, 100, 1,000 and
//! 10,000 parents spread over the shard. Prints the median and worst
//! latency of each size. Run it in release.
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
    let (address, _server) = pipestream_search::harness::start_empty_node(NodeConfig {
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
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
    for asked in [1u64, 10, 100, 1_000, 10_000] {
        let asked = asked.min(parents_total);
        let stride = (parents_total / asked).max(1);
        let parent_ids: Vec<u64> = (0..asked).map(|i| i * stride).collect();
        let mut samples = Vec::new();
        let mut listed = 0;
        for _ in 0..repeat {
            let t = Instant::now();
            let reply = client
                .expand_parents(ExpandParentsRequest {
                    parent_ids: parent_ids.clone(),
                    max_rows_per_parent: chunks as u32,
                    ..Default::default()
                })
                .await
                .map_err(|e| e.to_string())?
                .into_inner();
            samples.push(t.elapsed());
            listed = reply.parents.iter().map(|p| p.rows.len()).sum::<usize>();
        }
        let (median, worst) = summary(samples);
        println!("parents={asked:>6} rows_listed={listed:>7} median={median:?} worst={worst:?}");
    }
    Ok(())
}
