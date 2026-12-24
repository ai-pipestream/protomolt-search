//! The remote path (`--nodes`): stream the chunks and embeddings files
//! shard by shard into already-running nodes (e.g. on a second host),
//! instead of building the join in memory. Nothing is buffered beyond the
//! channel window, so the driver stays in the tens of MB at any corpus
//! size.

use super::*;

/// What one remote driver run needs, from its flags and the files.
struct Plan {
    chunks_path: String,
    embeddings_path: String,
    node_addrs: Vec<String>,
    /// Vectors-only ingest: skip the document phase and the analysis
    /// sidecar entirely. Used to build vector-leg experiment clusters
    /// (shard-count ladders) straight from the embeddings file.
    vectors_only: bool,
    /// `--resume`: continue a shard from the rows its node already holds
    /// (a driver that died, a node restarted mid-ingest; the WAL keeps
    /// the tail). The node reports documents and vectors; vectors the
    /// last block did not finish are sent first, then the blocks resume
    /// after the documents.
    resume: bool,
    columns: Columns,
    /// Each shard's `[start, end)` in file order.
    bounds: Vec<(usize, usize)>,
    first_shard: usize,
    end_shard: usize,
    dim: usize,
    /// Rows per ingest block (documents, then their vectors).
    block_rows: usize,
}

/// Ingest into the nodes listed in `nodes_arg`, this driver's shard range
/// only.
pub(crate) async fn run(
    nodes_arg: String,
    security: ToolClient,
) -> Result<(), Box<dyn std::error::Error>> {
    let Some((plan, shift, scale)) = plan(nodes_arg, &security)? else {
        return Ok(());
    };
    // Broadcast only to this driver's range: nodes outside it may already
    // hold vectors (another driver's shards), where provider configuration is a
    // failed_precondition rather than an idempotent retry.
    let coordinator =
        CoordinatorServiceImpl::new(plan.node_addrs[plan.first_shard..plan.end_shard].to_vec())
            .with_bm25(
                Some(arg("analysis-addr", "http://127.0.0.1:59111")),
                Default::default(),
            );
    configure_backends(&coordinator, plan.dim, &shift, &scale).await;
    for (shard, addr) in plan
        .node_addrs
        .iter()
        .enumerate()
        .take(plan.end_shard)
        .skip(plan.first_shard)
    {
        ingest_shard(&plan, &security, shard, addr).await?;
    }
    eprintln!("remote ingest complete");
    Ok(())
}

/// Read the flags and the files into a [`Plan`] and the calibration, or
/// `None` after `--fit-only` has published the calibration.
#[allow(clippy::type_complexity)]
fn plan(
    nodes_arg: String,
    security: &ToolClient,
) -> Result<Option<(Plan, Vec<f32>, Vec<f32>)>, Box<dyn std::error::Error>> {
    let chunks_path = arg("chunks", "/work/court-corpus/chunks.ndjson");
    let embeddings_path = arg("embeddings", "/work/court-corpus/embeddings-static.bin");
    let node_addrs: Vec<String> = nodes_arg
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| security.url(s))
        .collect();
    let n_shards = node_addrs.len();
    if n_shards == 0 {
        return Err("--nodes must list at least one node".into());
    }
    let vectors_only = std::env::args().any(|a| a == "--vectors-only");
    let resume = std::env::args().any(|a| a == "--resume");
    let columns = Columns::from_args()?;
    let (first_shard, end_shard, split_points) = shard_range(n_shards)?;
    let m = corpus_count(vectors_only, &chunks_path, &embeddings_path)?;
    let bounds = shard_bounds(m, n_shards, &split_points)?;
    eprintln!(
        "remote ingest: {m} chunks over {n_shards} nodes ({}/shard equal basis), \
         this driver handles shards {first_shard}..{end_shard}",
        m / n_shards
    );

    // Calibration: stride sample streamed from the embeddings file, or
    // the shared fit at --calibration=<path>. With per-block (v7)
    // calibration this is only the SEED every block starts from — a
    // sealed 8192-row block refits on its own rows — so it survives as
    // the open block's fit and as the precondition AddVectors checks.
    let (dim, _) = court::EmbeddingReader::open(std::path::Path::new(&embeddings_path))?;
    let dim = dim as usize;
    let calibration_path = arg("calibration", "");
    let block_rows: usize = arg("ingest-block", "8192")
        .parse()
        .map_err(|e| format!("--ingest-block: {e}"))?;
    if block_rows == 0 {
        return Err("--ingest-block must be at least 1".into());
    }
    let (shift, scale) = load_or_fit_calibration(&calibration_path, &embeddings_path, dim)?;
    // `--fit-only` stops here: one driver fits and publishes the file,
    // then the per-shard drivers all load it instead of re-streaming the
    // embeddings file once each.
    if std::env::args().any(|a| a == "--fit-only") {
        eprintln!("--fit-only: calibration ready, no shards touched");
        return Ok(None);
    }
    let plan = Plan {
        chunks_path,
        embeddings_path,
        node_addrs,
        vectors_only,
        resume,
        columns,
        bounds,
        first_shard,
        end_shard,
        dim,
        block_rows,
    };
    Ok(Some((plan, shift, scale)))
}

/// The split points (`--split-points`) and this driver's shard range
/// (`--first-shard`, `--end-shard`). Several drivers can run in
/// parallel, each owning a disjoint slice of the SAME full node list.
/// Block offsets stay global (per = m / n_shards), so the union of
/// ranges reproduces the single sequential run exactly.
fn shard_range(n_shards: usize) -> Result<(usize, usize, Vec<usize>), Box<dyn std::error::Error>> {
    // Bandwidth-proportional fleets need unequal shards: explicit split
    // points (chunk indexes, ascending, exclusive ends; the last shard
    // runs to the corpus end) override the equal m/n block math.
    let split_points: Vec<usize> = match arg("split-points", "").as_str() {
        "" => Vec::new(),
        spec => spec
            .split(',')
            .map(|x| x.trim().parse())
            .collect::<Result<_, _>>()?,
    };
    let first_shard: usize = arg("first-shard", "0").parse()?;
    let end_shard: usize = match arg("end-shard", "").as_str() {
        "" => n_shards,
        s => s.parse()?,
    };
    if first_shard >= end_shard || end_shard > n_shards {
        return Err(format!(
            "--first-shard={first_shard} --end-shard={end_shard} out of range for {n_shards} nodes"
        )
        .into());
    }
    Ok((first_shard, end_shard, split_points))
}

/// Counts: positional ids == file order, established by the stage-1
/// integrity check (chunk count == embedding count). Vectors-only
/// ingest reads the count straight off the fixed-stride embeddings
/// file instead of walking the chunks file.
/// `--chunk-count=<m>` skips the counting walk, which reads the whole
/// chunks file (a rebuild's N parallel drivers would each pay it to
/// learn the same number). Correctness does not rest on the walk: the
/// doc feeder asserts (opinion_id, ordinal) equality at EVERY position
/// against the embeddings file, and each shard asserts it sent exactly
/// its share, so a wrong count cannot silently mis-join — it fails the
/// ingest. The plan stage prints the count to pass here.
fn corpus_count(
    vectors_only: bool,
    chunks_path: &str,
    embeddings_path: &str,
) -> Result<usize, Box<dyn std::error::Error>> {
    let declared_count: usize = arg("chunk-count", "0").parse()?;
    let m = if vectors_only || declared_count > 0 {
        let (dim_probe, _) = court::EmbeddingReader::open(std::path::Path::new(embeddings_path))?;
        let rec = 12 + dim_probe as u64 * 4;
        let from_file = ((std::fs::metadata(embeddings_path)?.len() - 12) / rec) as usize;
        if declared_count > 0 && declared_count != from_file {
            return Err(format!(
                "--chunk-count={declared_count} disagrees with the embeddings file's \
                 {from_file} records"
            )
            .into());
        }
        from_file
    } else {
        let mut m = 0usize;
        for chunk in court::read_chunks(std::path::Path::new(chunks_path))? {
            chunk?;
            m += 1;
        }
        m
    };
    Ok(m)
}

/// Shard block bounds: equal blocks, or the explicit split points.
fn shard_bounds(
    m: usize,
    n_shards: usize,
    split_points: &[usize],
) -> Result<Vec<(usize, usize)>, Box<dyn std::error::Error>> {
    let per = m / n_shards;
    let bounds: Vec<(usize, usize)> = if split_points.is_empty() {
        (0..n_shards)
            .map(|i| (i * per, if i == n_shards - 1 { m } else { (i + 1) * per }))
            .collect()
    } else {
        if split_points.len() != n_shards - 1 {
            return Err(format!(
                "--split-points needs {} points for {} nodes",
                n_shards - 1,
                n_shards
            )
            .into());
        }
        let mut edges = vec![0usize];
        edges.extend(split_points);
        edges.push(m);
        if !edges.windows(2).all(|w| w[0] < w[1]) {
            return Err("--split-points must be ascending and inside the corpus".into());
        }
        edges.windows(2).map(|w| (w[0], w[1])).collect()
    };
    Ok(bounds)
}

/// One shard: resume where the node stands (with `--resume`), then the
/// vectors alone or documents and vectors in blocks, then flush.
async fn ingest_shard(
    plan: &Plan,
    security: &ToolClient,
    shard: usize,
    addr: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let t0 = Instant::now();
    let (start, end) = plan.bounds[shard];
    let n = end - start;
    let mut client = NodeServiceClient::new(security.connect(addr).await?);

    // Rows this node already holds, when resuming.
    let mut done = 0usize;
    if plan.resume && !plan.vectors_only {
        done = resume_shard(plan, &mut client, shard).await?;
    }

    if plan.vectors_only {
        send_vectors_only(plan, &mut client, start, n).await?;
    } else {
        send_blocks(plan, &mut client, shard, done).await?;
    }

    let flushed = client.flush(FlushRequest {}).await?.into_inner();
    assert!(flushed.written);
    eprintln!(
        "shard {shard}: {n} chunks ingested + flushed ({} vectors, {} docs) in {:?}",
        flushed.num_vectors,
        flushed.num_documents,
        t0.elapsed()
    );
    Ok(())
}

/// The rows the node already holds: its document count, after sending
/// the vectors of a last block whose documents landed and vectors did
/// not.
async fn resume_shard(
    plan: &Plan,
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    shard: usize,
) -> Result<usize, Box<dyn std::error::Error>> {
    let (start, end) = plan.bounds[shard];
    let n = end - start;
    let dim = plan.dim;
    let health = client.health(HealthRequest {}).await?.into_inner();
    let docs = health.bm25_docs as usize;
    let vectors = health.num_vectors as usize;
    if docs > n || vectors > docs {
        return Err(format!(
            "shard {shard}: node holds {docs} documents and {vectors} vectors; \
             expected at most {n} documents and no more vectors than documents"
        )
        .into());
    }
    if vectors < docs {
        // The last block's documents landed, its vectors did not.
        let ep = plan.embeddings_path.clone();
        let from = start + vectors;
        let count = docs - vectors;
        let vf = tokio::task::spawn_blocking(move || -> Result<Vec<f32>, String> {
            let mut emb = EmbBlock::open(&ep, from as u64, dim).map_err(|e| e.to_string())?;
            let mut values = Vec::with_capacity(count * dim);
            for _ in 0..count {
                values.extend(emb.next_vector().map_err(|e| e.to_string())?);
            }
            Ok(values)
        });
        let values = vf.await??;
        let batches: Vec<AddVectorsRequest> = values
            .chunks(512 * dim)
            .map(|batch| AddVectorsRequest {
                materialized_rows: Vec::new(),
                vectors: batch.to_vec(),
                dim: dim as u32,
            })
            .collect();
        let response = client
            .add_vectors(tokio_stream::iter(batches))
            .await?
            .into_inner();
        if response.added as usize != count {
            return Err(format!(
                "shard {shard}: resume sent {count} vectors, node added {}",
                response.added
            )
            .into());
        }
        eprintln!("  shard {shard}: resume completed {count} vectors for rows {from}..");
    }
    let done = docs;
    eprintln!("  shard {shard}: resuming after {done}/{n} rows");
    Ok(done)
}

/// Vectors for rows the shard already holds as documents (an image
/// rebuild over kept postings): a direct seek into the fixed-stride
/// embeddings file.
async fn send_vectors_only(
    plan: &Plan,
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    start: usize,
    n: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let dim = plan.dim;
    let (tx, rx) = mpsc::channel::<AddVectorsRequest>(8);
    let ep = plan.embeddings_path.clone();
    let vf = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let mut emb = EmbBlock::open(&ep, start as u64, dim).map_err(|e| e.to_string())?;
        let mut batch: Vec<f32> = Vec::with_capacity(512 * dim);
        for _ in 0..n {
            batch.extend(emb.next_vector().map_err(|e| e.to_string())?);
            if batch.len() == 512 * dim {
                tx.blocking_send(AddVectorsRequest {
                    materialized_rows: Vec::new(),
                    vectors: std::mem::replace(&mut batch, Vec::with_capacity(512 * dim)),
                    dim: dim as u32,
                })
                .map_err(|e| e.to_string())?;
            }
        }
        if !batch.is_empty() {
            tx.blocking_send(AddVectorsRequest {
                materialized_rows: Vec::new(),
                vectors: batch,
                dim: dim as u32,
            })
            .map_err(|e| e.to_string())?;
        }
        Ok(())
    });
    let vecs = client
        .add_vectors(ReceiverStream::new(rx))
        .await?
        .into_inner();
    vf.await??;
    assert_eq!(vecs.added as usize, n);
    Ok(())
}

/// One block of documents and the same rows' vectors.
type Block = (Vec<AddDocumentsRequest>, Vec<f32>);

/// Documents and vectors in blocks: each block's documents, then the
/// same rows' vectors, before the next block. Ids and slots align 1:1
/// within a block, and on the segment layout a tail that holds both
/// seals only when the two agree, so the block is the longest a seal
/// ever waits. The reader walks the chunks file and the embeddings block
/// in lock step, asserting key equality at every position; both files
/// were written in the same order, so that equality IS the join.
async fn send_blocks(
    plan: &Plan,
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    shard: usize,
    done: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let (start, end) = plan.bounds[shard];
    let n = end - start;
    let dim = plan.dim;
    let (btx, mut brx) = mpsc::channel::<Block>(2);
    let feed = Feed {
        chunks_path: plan.chunks_path.clone(),
        embeddings_path: plan.embeddings_path.clone(),
        columns: plan.columns.clone(),
        first_row: start + done,
        end,
        expected: n - done,
        dim,
        block_rows: plan.block_rows,
        shard,
    };
    let feeder = tokio::task::spawn_blocking(move || feed_blocks(feed, btx));
    let mut added_docs = done;
    let mut added_vectors = done;
    let mut next_report = (done / 100_000 + 1) * 100_000;
    while let Some((docs, vectors)) = brx.recv().await {
        let rows = docs.len();
        send_block(client, shard, docs, vectors, dim).await?;
        added_docs += rows;
        added_vectors += rows;
        if added_docs >= next_report {
            eprintln!("  shard {shard}: {added_docs}/{n} rows ingested");
            next_report += 100_000;
        }
    }
    feeder.await??;
    assert_eq!(added_docs, n);
    assert_eq!(added_vectors, n);
    Ok(())
}

/// Send one block: its documents, then its vectors in batches of 512,
/// each checked for the count the node added.
async fn send_block(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    shard: usize,
    docs: Vec<AddDocumentsRequest>,
    vectors: Vec<f32>,
    dim: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let rows = docs.len();
    let response = client
        .add_documents(tokio_stream::iter(docs))
        .await?
        .into_inner();
    if response.added as usize != rows {
        return Err(format!(
            "shard {shard}: a block of {rows} documents added {}",
            response.added
        )
        .into());
    }
    let batches: Vec<AddVectorsRequest> = vectors
        .chunks(512 * dim)
        .map(|batch| AddVectorsRequest {
            materialized_rows: Vec::new(),
            vectors: batch.to_vec(),
            dim: dim as u32,
        })
        .collect();
    let response = client
        .add_vectors(tokio_stream::iter(batches))
        .await?
        .into_inner();
    if response.added as usize != rows {
        return Err(format!(
            "shard {shard}: a block of {rows} vectors added {}",
            response.added
        )
        .into());
    }
    Ok(())
}

/// What the blocking block reader needs.
struct Feed {
    chunks_path: String,
    embeddings_path: String,
    columns: Columns,
    /// The first file row to send.
    first_row: usize,
    /// The file row after the shard's last.
    end: usize,
    /// Rows this run has to send.
    expected: usize,
    dim: usize,
    block_rows: usize,
    shard: usize,
}

/// Walk the chunks file and the embeddings file in lock step from
/// `first_row` to `end` and send blocks of `block_rows` documents with
/// their vectors.
fn feed_blocks(feed: Feed, btx: mpsc::Sender<Block>) -> Result<(), String> {
    use std::io::BufRead;
    let Feed {
        chunks_path,
        embeddings_path,
        columns,
        first_row,
        end,
        expected,
        dim,
        block_rows,
        shard,
    } = feed;
    let spec = analysis_spec();
    let mut emb =
        EmbBlock::open(&embeddings_path, first_row as u64, dim).map_err(|e| e.to_string())?;
    let file = std::fs::File::open(&chunks_path).map_err(|e| e.to_string())?;
    let mut sent = 0usize;
    let mut docs: Vec<AddDocumentsRequest> = Vec::with_capacity(block_rows);
    let mut vectors: Vec<f32> = Vec::with_capacity(block_rows * dim);
    for (i, line) in std::io::BufReader::new(file).lines().enumerate() {
        if i < first_row {
            line.map_err(|e| e.to_string())?;
            continue;
        }
        if i >= end {
            break;
        }
        let line = line.map_err(|e| e.to_string())?;
        let chunk: Chunk = serde_json::from_str(&line).map_err(|e| e.to_string())?;
        let (key, vector) = emb.next_record().map_err(|e| e.to_string())?;
        if key != (chunk.opinion_id, chunk.ordinal) {
            return Err(format!(
                "chunk/embedding order mismatch at shard {shard} position {i}: \
                 chunk ({}, {}), embedding ({}, {})",
                chunk.opinion_id, chunk.ordinal, key.0, key.1
            ));
        }
        docs.push(document(chunk, &spec, &columns));
        vectors.extend(vector);
        sent += 1;
        if docs.len() == block_rows {
            btx.blocking_send((
                std::mem::replace(&mut docs, Vec::with_capacity(block_rows)),
                std::mem::replace(&mut vectors, Vec::with_capacity(block_rows * dim)),
            ))
            .map_err(|e| e.to_string())?;
        }
    }
    if !docs.is_empty() {
        btx.blocking_send((docs, vectors))
            .map_err(|e| e.to_string())?;
    }
    if sent != expected {
        return Err(format!("shard {shard}: sent {sent} of {expected} rows"));
    }
    Ok(())
}
