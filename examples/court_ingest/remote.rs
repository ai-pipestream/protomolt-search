//! The remote path (`--nodes`): stream the chunks and embeddings files
//! shard by shard into already-running nodes (e.g. on a second host),
//! instead of building the join in memory. Nothing is buffered beyond the
//! channel window, so the driver stays in the tens of MB at any corpus
//! size.

use super::corpus::{corpus_count, Corpus};
use super::*;

#[path = "blocks.rs"]
mod blocks;
use blocks::{check_pair, send_blocks};
#[path = "held.rs"]
mod held;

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
    /// What made the embeddings file, when it records that.
    model_record: Option<court::Provenance>,
    /// The model every vector batch names: the record's, else the
    /// `--embedding-model` flag's.
    model: String,
    /// The chunks the run leaves out, as the record names them.
    skip: Option<court::SkipList>,
    /// The chunks in the source: the rows kept and the chunks left out.
    corpus: Corpus,
}

/// Ingest into the nodes listed in `nodes_arg`, this driver's shard range
/// only.
pub(crate) async fn run(
    nodes_arg: String,
    security: ToolClient,
) -> Result<(), Box<dyn std::error::Error>> {
    let Some((plan, backend)) = plan(nodes_arg, &security)? else {
        return Ok(());
    };
    check_models(&plan, &security).await?;
    // Broadcast only to this driver's range: nodes outside it may already
    // hold vectors (another driver's shards), where provider configuration is a
    // failed_precondition rather than an idempotent retry.
    let coordinator =
        CoordinatorServiceImpl::new(plan.node_addrs[plan.first_shard..plan.end_shard].to_vec())
            .with_bm25(
                Some(arg("analysis-addr", "http://127.0.0.1:59111")),
                Default::default(),
            );
    let range = &plan.node_addrs[plan.first_shard..plan.end_shard];
    configure_backends(&coordinator, &security, range, &backend, plan.dim).await?;
    let mut indexed = 0u64;
    for (shard, addr) in plan
        .node_addrs
        .iter()
        .enumerate()
        .take(plan.end_shard)
        .skip(plan.first_shard)
    {
        indexed += ingest_shard(&plan, &security, shard, addr).await?;
    }
    report_indexed(&plan, indexed)?;
    eprintln!(
        "remote ingest complete; vector backend: {}",
        backend.describe()
    );
    Ok(())
}

/// Check what this driver's shards hold: their share of the rows, and, when
/// the driver covers every shard, the rows plus the chunks left out against
/// the source.
fn report_indexed(plan: &Plan, indexed: u64) -> Result<(), String> {
    let share: usize = plan.bounds[plan.first_shard..plan.end_shard]
        .iter()
        .map(|(start, end)| end - start)
        .sum();
    if indexed != share as u64 {
        return Err(format!(
            "shards {}..{} hold {indexed} rows, but their share is {share}",
            plan.first_shard, plan.end_shard
        ));
    }
    let corpus = plan.corpus;
    if plan.first_shard != 0 || plan.end_shard != plan.node_addrs.len() {
        eprintln!(
            "shards {}..{} hold their {share} rows of {}",
            plan.first_shard, plan.end_shard, corpus.rows
        );
        return Ok(());
    }
    match corpus.lines {
        Some(source) => report_totals(plan.skip.as_ref(), indexed, corpus.left_out, source),
        None => {
            eprintln!(
                "{indexed} rows indexed, {} left out; the chunks file was not counted \
                 (--chunk-count or --vectors-only)",
                corpus.left_out
            );
            Ok(())
        }
    }
}

/// Refuse to touch any node of this driver's range whose model is not the
/// one its vector batches will name.
async fn check_models(
    plan: &Plan,
    security: &ToolClient,
) -> Result<(), Box<dyn std::error::Error>> {
    let range = plan.first_shard..plan.end_shard;
    for (shard, addr) in plan
        .node_addrs
        .iter()
        .enumerate()
        .take(range.end)
        .skip(range.start)
    {
        let mut client = NodeServiceClient::new(security.connect(addr).await?);
        let health = client.health(HealthRequest {}).await?.into_inner();
        let held = health.vector_embedding.map(|e| e.model).unwrap_or_default();
        if held != plan.model {
            return Err(format!(
                "the embeddings were made by {:?}, but shard {shard} at {addr} is bound to {held:?}",
                plan.model
            )
            .into());
        }
    }
    Ok(())
}

/// Read the flags and the files into a [`Plan`] and the vector backend, or
/// `None` after `--fit-only` has published the calibration.
fn plan(
    nodes_arg: String,
    security: &ToolClient,
) -> Result<Option<(Plan, Backend)>, Box<dyn std::error::Error>> {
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
    let skip = skip_list_arg()?;
    let corpus = corpus_count(vectors_only, &chunks_path, &embeddings_path, skip.as_ref())?;
    let m = corpus.rows;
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
    let model_record = checked_record(&embeddings_path, dim, m)?;
    court::check_skips(model_record.as_ref(), skip.as_ref())?;
    let model = batch_model(model_record.as_ref())?;
    let calibration_path = arg("calibration", "");
    let block_rows: usize = arg("ingest-block", "8192")
        .parse()
        .map_err(|e| format!("--ingest-block: {e}"))?;
    if block_rows == 0 {
        return Err("--ingest-block must be at least 1".into());
    }
    let fit_only = std::env::args().any(|a| a == "--fit-only");
    let backend =
        Backend::from_args(|| load_or_fit_calibration(&calibration_path, &embeddings_path, dim))?;
    if fit_only && matches!(backend, Backend::Hnsw(_)) {
        return Err("--fit-only fits the TurboVec calibration; the hnsw backend has none".into());
    }
    // `--fit-only` stops here: one driver fits and publishes the file,
    // then the per-shard drivers all load it instead of re-streaming the
    // embeddings file once each.
    if fit_only {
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
        model_record,
        model,
        skip,
        corpus,
    };
    Ok(Some((plan, backend)))
}

/// The model each vector batch names: the record's, else the
/// `--embedding-model` flag's. A flag that names another model than the
/// record is refused, naming both.
fn batch_model(record: Option<&court::Provenance>) -> Result<String, String> {
    let flag =
        std::env::args().find_map(|arg| arg.strip_prefix("--embedding-model=").map(str::to_string));
    match (record, flag) {
        (Some(record), Some(flag)) if flag != record.model => Err(format!(
            "--embedding-model={flag:?}, but the embeddings file's record says {:?}; \
             pass the record's model or no flag",
            record.model
        )),
        (Some(record), _) => Ok(record.model.clone()),
        (None, _) => pipestream_search::security::embedding_model_flag(),
    }
}

/// The record of what made the embeddings file, when it has one. A record of
/// another width or of another number of rows is refused.
fn checked_record(
    embeddings_path: &str,
    dim: usize,
    rows: usize,
) -> Result<Option<court::Provenance>, String> {
    let Some(record) = court::Provenance::read(std::path::Path::new(embeddings_path))? else {
        return Ok(None);
    };
    if record.dims as usize != dim {
        return Err(format!(
            "the model record says {} dims, the file has {dim}",
            record.dims
        ));
    }
    if record.records != rows as u64 {
        return Err(format!(
            "the model record says {} embeddings, but the run has {rows} rows: \
             one of the files is cut short or belongs to another run",
            record.records
        ));
    }
    Ok(Some(record))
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
) -> Result<u64, Box<dyn std::error::Error>> {
    let t0 = Instant::now();
    let (start, end) = plan.bounds[shard];
    let n = end - start;
    let mut client = NodeServiceClient::new(security.connect(addr).await?);
    let health = client.health(HealthRequest {}).await?.into_inner();
    let held = health.vector_embedding.map(|e| e.model).unwrap_or_default();
    court::check_model(
        plan.model_record.as_ref(),
        &held,
        &format!("shard {shard} at {addr}"),
    )?;

    // Rows this node already holds, when resuming.
    let mut done = 0usize;
    if plan.resume && !plan.vectors_only {
        done = resume_shard(plan, &mut client, shard).await?;
    }

    if plan.vectors_only {
        if health.bm25_docs > 0 {
            // Row by row, the vectors go to the text already there.
            held::check_held(plan, &mut client, shard, n).await?;
        }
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
    Ok(if plan.vectors_only {
        flushed.num_vectors
    } else {
        flushed.num_documents
    })
}

/// The rows the node already holds: its document count, after sending
/// the vectors of a last block whose documents landed and vectors did
/// not.
async fn resume_shard(
    plan: &Plan,
    client: &mut NodeServiceClient<pipestream_search::http2::Channel>,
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
    if docs > 0 {
        held::check_held(plan, client, shard, docs).await?;
    }
    if vectors < docs {
        // The last block's documents landed, its vectors did not.
        let ep = plan.embeddings_path.clone();
        let cp = plan.chunks_path.clone();
        let skip = plan.skip.clone();
        let from = start + vectors;
        let count = docs - vectors;
        let vf = tokio::task::spawn_blocking(move || {
            paired_vectors(&cp, &ep, skip.as_ref(), shard, from..from + count, dim)
        });
        let (values, spans) = vf.await??;
        let mut batches = court::vector_batches(&values, &spans, dim, 512, &plan.model)?;
        batches[0].first_row = health.waits_for_vector;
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

/// The vectors of the file rows `rows` with their spans, each one paired
/// with its chunk by key: a vector covers its chunk's whole text.
fn paired_vectors(
    chunks_path: &str,
    embeddings_path: &str,
    skip: Option<&court::SkipList>,
    shard: usize,
    rows: std::ops::Range<usize>,
    dim: usize,
) -> Result<(Vec<f32>, Vec<OffsetSpan>), String> {
    let mut emb =
        EmbBlock::open(embeddings_path, rows.start as u64, dim).map_err(|e| e.to_string())?;
    let file = std::fs::File::open(chunks_path).map_err(|e| e.to_string())?;
    let mut lines = court::kept_lines(std::io::BufReader::new(file), skip).skip(rows.start);
    let mut values = Vec::with_capacity(rows.len() * dim);
    let mut spans = Vec::with_capacity(rows.len());
    for position in rows {
        let line = lines
            .next()
            .ok_or_else(|| format!("the chunks file ends before row {position}"))??;
        let chunk: Chunk = serde_json::from_str(&line).map_err(|e| e.to_string())?;
        let (key, vector) = emb.next_record().map_err(|e| e.to_string())?;
        check_pair(shard, position, &chunk, key)?;
        spans.push(court::whole_body_span(chunk.chunk_id, &chunk.text)?);
        values.extend(vector);
    }
    Ok((values, spans))
}

/// Vectors for rows the shard already holds as documents (an image
/// rebuild over kept postings): a direct seek into the fixed-stride
/// embeddings file.
async fn send_vectors_only(
    plan: &Plan,
    client: &mut NodeServiceClient<pipestream_search::http2::Channel>,
    start: usize,
    n: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let dim = plan.dim;
    let (tx, rx) = mpsc::channel::<AddVectorsRequest>(8);
    let ep = plan.embeddings_path.clone();
    let model = plan.model.clone();
    let vf = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let mut emb = EmbBlock::open(&ep, start as u64, dim).map_err(|e| e.to_string())?;
        let mut batch: Vec<f32> = Vec::with_capacity(512 * dim);
        for _ in 0..n {
            batch.extend(emb.next_vector().map_err(|e| e.to_string())?);
            if batch.len() == 512 * dim {
                tx.blocking_send(AddVectorsRequest::vectors_only(
                    std::mem::replace(&mut batch, Vec::with_capacity(512 * dim)),
                    dim as u32,
                    &model,
                ))
                .map_err(|e| e.to_string())?;
            }
        }
        if !batch.is_empty() {
            tx.blocking_send(AddVectorsRequest::vectors_only(batch, dim as u32, &model))
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    });
    let vecs = pipestream_search::harness::add_vectors(client, ReceiverStream::new(rx))
        .await?
        .into_inner();
    vf.await??;
    assert_eq!(vecs.added as usize, n);
    Ok(())
}
