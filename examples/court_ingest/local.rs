//! The local path: load and join the chunks and embeddings files in
//! memory, start in-process shard nodes that persist under `--out-dir`,
//! ingest, flush, then run sample hybrid cascade queries.

use super::*;

/// The join of the chunks file and the embeddings file, in chunk order.
type Joined = Vec<(Chunk, Vec<f32>)>;

/// The local path, from its flags to the persisted shards.
pub(crate) async fn run(security: ToolClient) -> Result<(), Box<dyn std::error::Error>> {
    let chunks_path = arg("chunks", "/work/court-corpus/chunks.ndjson");
    let embeddings_path = arg("embeddings", "/work/court-corpus/embeddings.bin");
    let out_dir = arg("out-dir", "/work/court-corpus/shards");
    let n_shards: usize = arg("shards", "4").parse()?;
    let limit: usize = arg("limit", "0").parse()?;
    let sidecar_port: u16 = arg("sidecar-port", "59101").parse()?;
    std::fs::create_dir_all(&out_dir)?;
    let columns = Columns::from_args()?;

    let record = court::Provenance::read(std::path::Path::new(&embeddings_path))?;
    let skip = skip_list_arg()?;
    court::check_skips(record.as_ref(), skip.as_ref())?;
    let source = ChunkSource {
        chunks_path: &chunks_path,
        embeddings_path: &embeddings_path,
        limit,
        skip: skip.as_ref(),
    };
    let (joined, dim, walked) = load_joined(&source)?;
    let m = joined.len();
    let backend = Backend::from_args(|| Ok(fit_on_stride(&joined, dim)))?;
    let (sidecar_child, analysis_addr) = start_analysis(sidecar_port).await?;

    let embedding = pipestream_search::security::embedding_flags(dim)?;
    court::check_model(record.as_ref(), &embedding.model, "each in-process node")?;
    let per = m / n_shards;
    let (node_addrs, node_handles) = start_shards(
        n_shards,
        per,
        &embedding,
        &out_dir,
        &analysis_addr,
        backend.kind(),
    )
    .await;
    let coordinator = CoordinatorServiceImpl::new(node_addrs.clone())
        .with_bm25(Some(analysis_addr), Default::default())
        .with_vector_field(
            "vector",
            &pipestream_search::security::embedding_model_flag()?,
        );
    configure_backends(&coordinator, &security, &node_addrs, &backend, dim).await?;

    ingest_shards(&security, &node_addrs, &joined, dim, &columns).await?;
    let indexed = flush_shards(&security, &node_addrs).await;
    if limit == 0 {
        report_totals(skip.as_ref(), indexed, walked.left_out, walked.lines)?;
    }
    sample_queries(&security, &coordinator, &node_addrs, &joined).await?;

    for handle in node_handles {
        handle.abort();
    }
    if let Some(mut child) = sidecar_child {
        let _ = child.kill();
    }
    eprintln!(
        "\ningest complete; shards persisted under {out_dir}; vector backend: {}",
        backend.describe()
    );
    Ok(())
}

/// The files the local run reads, how many chunks it takes and which it
/// leaves out.
struct ChunkSource<'a> {
    chunks_path: &'a str,
    embeddings_path: &'a str,
    /// The first chunks kept to load, or 0 for all.
    limit: usize,
    skip: Option<&'a court::SkipList>,
}

/// How many chunks file lines the walk read, and how many of them it left
/// out.
struct Walked {
    lines: u64,
    left_out: u64,
}

/// Load the chunks (the first `limit` kept, when not 0) and join each with
/// its embedding by (opinion, ordinal). A key either file holds twice, a
/// chunk without an embedding, or (when every chunk is read) an embedding
/// without a chunk or a listed chunk the file lacks, is an error.
fn load_joined(
    source: &ChunkSource<'_>,
) -> Result<(Joined, usize, Walked), Box<dyn std::error::Error>> {
    let (chunks_path, embeddings_path, limit) =
        (source.chunks_path, source.embeddings_path, source.limit);
    let t0 = Instant::now();
    let mut chunks: Vec<Chunk> = Vec::new();
    let mut chunk_keys = std::collections::HashSet::new();
    let mut tally = source.skip.map(court::SkipList::tally);
    let mut lines = 0u64;
    for chunk in court::read_chunks(std::path::Path::new(chunks_path))? {
        let chunk = chunk?;
        lines += 1;
        if tally.as_mut().is_some_and(|t| t.leave_out(chunk.chunk_id)) {
            continue;
        }
        if !chunk_keys.insert((chunk.opinion_id, chunk.ordinal)) {
            return Err(repeated_key("chunks", chunk.opinion_id, chunk.ordinal).into());
        }
        chunks.push(chunk);
        if limit > 0 && chunks.len() >= limit {
            break;
        }
    }
    let mut embeddings: HashMap<(u64, u32), Vec<f32>> = HashMap::new();
    let (dim, reader) = court::EmbeddingReader::open(std::path::Path::new(embeddings_path))?;
    let dim = dim as usize;
    for record in reader {
        let record = record?;
        let key = (record.opinion_id, record.ordinal);
        if embeddings.insert(key, record.vector).is_some() {
            return Err(repeated_key("embeddings", key.0, key.1).into());
        }
    }
    let mut joined: Joined = Vec::with_capacity(chunks.len());
    let mut missing = Vec::new();
    for chunk in chunks {
        match embeddings.remove(&(chunk.opinion_id, chunk.ordinal)) {
            Some(vector) => joined.push((chunk, vector)),
            None => missing.push((chunk.opinion_id, chunk.ordinal)),
        }
    }
    // With --limit the embeddings file runs past the chunks read, so its
    // leftover records are expected; without it they are an error.
    let mut unmatched: Vec<(u64, u32)> = if limit > 0 {
        Vec::new()
    } else {
        embeddings.into_keys().collect()
    };
    unmatched.sort_unstable();
    if !missing.is_empty() || !unmatched.is_empty() {
        return Err(join_error(&missing, &unmatched).into());
    }
    let left_out = match tally {
        Some(tally) if limit == 0 => tally.finish()?,
        Some(tally) => tally.left_out(),
        None => 0,
    };
    eprintln!(
        "loaded {} chunks joined with dim-{dim} embeddings in {:?}",
        joined.len(),
        t0.elapsed()
    );
    Ok((joined, dim, Walked { lines, left_out }))
}

/// The error for a key (opinion, ordinal) that a file holds twice: the
/// join would keep only one of the two.
fn repeated_key(file: &str, opinion: u64, ordinal: u32) -> String {
    format!("the {file} file holds the key ({opinion}, {ordinal}) more than once")
}

/// The error for a chunks file and an embeddings file that do not pair
/// up: each count, with the first keys (opinion, ordinal) of each.
fn join_error(missing: &[(u64, u32)], unmatched: &[(u64, u32)]) -> String {
    fn first(keys: &[(u64, u32)]) -> String {
        let shown: Vec<String> = keys
            .iter()
            .take(5)
            .map(|(opinion, ordinal)| format!("({opinion}, {ordinal})"))
            .collect();
        let more = if keys.len() > shown.len() {
            ", ..."
        } else {
            ""
        };
        format!("{}{more}", shown.join(", "))
    }
    format!(
        "the chunks and embeddings files do not pair up: {} chunks have no \
         embedding [{}] and {} embeddings have no chunk [{}]",
        missing.len(),
        first(missing),
        unmatched.len(),
        first(unmatched)
    )
}

/// Calibration on a stride sample: every 37th joined vector.
fn fit_on_stride(joined: &Joined, dim: usize) -> (Vec<f32>, Vec<f32>) {
    let sample: Vec<f32> = joined
        .iter()
        .step_by(37)
        .flat_map(|(_, v)| v.iter().copied())
        .collect();
    let (shift, scale) = harness::fit_calibration(dim, 4, &sample);
    eprintln!(
        "calibration fitted on {} sample vectors",
        sample.len() / dim
    );
    (shift, scale)
}

/// The analysis sidecar: the real binary, or the in-repo mock only with
/// `--allow-mock`. A mock-analyzed BM25 index looks healthy and scores
/// garbage, so falling back silently is never acceptable for a real
/// corpus.
async fn start_analysis(
    sidecar_port: u16,
) -> Result<(Option<std::process::Child>, String), Box<dyn std::error::Error>> {
    let mut sidecar_child = None;
    let analysis_addr = match start_sidecar(&arg("sidecar-bin", SIDECAR_BIN), sidecar_port) {
        Ok((child, addr)) => {
            eprintln!("analysis sidecar: native binary at {addr}");
            sidecar_child = Some(child);
            addr
        }
        Err(e) if std::env::args().any(|a| a == "--allow-mock") => {
            eprintln!("WARNING: real sidecar unavailable ({e}); using the in-repo mock");
            mock_analysis::start_mock_analysis().await.0
        }
        Err(e) => return Err(format!("analysis sidecar unavailable: {e}").into()),
    };
    Ok((sidecar_child, analysis_addr))
}

/// Start `n_shards` empty in-process nodes, shard `i` at slot offset
/// `i * per`, persisting to `out_dir/shard-<i>.tv`.
async fn start_shards(
    n_shards: usize,
    per: usize,
    embedding: &pipestream_search::pb::VectorEmbedding,
    out_dir: &str,
    analysis_addr: &str,
    vector_backend: &str,
) -> (Vec<String>, Vec<NodeHandle>) {
    let mut node_addrs = Vec::new();
    let mut node_handles = Vec::new();
    for shard in 0..n_shards {
        let start = shard * per;
        let (addr, handle) = harness::start_empty_node(NodeConfig {
            vector_embedding: Some(embedding.clone()),
            slot_offset: start as u64,
            index_path: Some(PathBuf::from(out_dir).join(format!("shard-{shard}.tv"))),
            analysis_addr: Some(analysis_addr.to_string()),
            vector_backend: vector_backend.to_string(),
            ..Default::default()
        })
        .await;
        node_addrs.push(addr);
        node_handles.push(handle);
    }
    (node_addrs, node_handles)
}

/// Ingest each shard's contiguous block in parallel: documents (with
/// lineage) then vectors. The last shard takes the remainder.
async fn ingest_shards(
    security: &ToolClient,
    node_addrs: &[String],
    joined: &Joined,
    dim: usize,
    columns: &Columns,
) -> Result<(), Box<dyn std::error::Error>> {
    let n_shards = node_addrs.len();
    let m = joined.len();
    let per = m / n_shards;
    let mut ingest_tasks = Vec::new();
    for (shard, addr) in node_addrs.iter().enumerate() {
        let start = shard * per;
        let end = if shard == n_shards - 1 {
            m
        } else {
            start + per
        };
        let block: Joined = joined[start..end].to_vec();
        ingest_tasks.push(tokio::spawn(ingest_block(
            security.clone(),
            shard,
            addr.clone(),
            block,
            dim,
            columns.clone(),
        )));
    }
    for task in ingest_tasks {
        let (shard, n, t) = task.await?;
        eprintln!("shard {shard}: {n} chunks ingested (vectors in {t:?})");
    }
    Ok(())
}

/// One shard's block: documents first so doc ids and vector slots align
/// 1:1, then the vectors in batches of 512.
async fn ingest_block(
    security: ToolClient,
    shard: usize,
    addr: String,
    block: Joined,
    dim: usize,
    columns: Columns,
) -> (usize, usize, std::time::Duration) {
    let n = block.len();
    let spec = analysis_spec();
    let mut client = NodeServiceClient::new(security.connect(&addr).await.unwrap());
    let (tx, rx) = mpsc::channel::<AddDocumentsRequest>(64);
    let feeder = tokio::spawn(async move {
        for (i, (chunk, _)) in block.iter().enumerate() {
            if i > 0 && i.is_multiple_of(20_000) {
                eprintln!("  shard {shard}: {i}/{n} documents analyzed");
            }
            tx.send(document(chunk.clone(), &spec, &columns))
                .await
                .unwrap();
        }
        let spans: Result<Vec<OffsetSpan>, String> = block
            .iter()
            .map(|(chunk, _)| court::whole_body_span(chunk.chunk_id, &chunk.text))
            .collect();
        let vectors: Vec<f32> = block.into_iter().flat_map(|(_, v)| v).collect();
        (vectors, spans.unwrap(), dim)
    });
    let docs = client
        .add_documents(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    let (vectors, spans, dim) = feeder.await.unwrap();
    assert_eq!(docs.added as usize, n);
    let t0 = Instant::now();
    let (tx, rx) = mpsc::channel(8);
    let model = pipestream_search::security::embedding_model_flag()
        .expect("run checks --embedding-model before any ingest");
    let vf = tokio::spawn(async move {
        let mut first_row = docs.first_row;
        for batch in court::vector_batches(&vectors, &spans, dim, 512, &model).unwrap() {
            let batch = batch.beside(first_row.take());
            tx.send(batch).await.unwrap();
        }
    });
    let vecs = client
        .add_vectors(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    vf.await.unwrap();
    assert_eq!(vecs.added as usize, n);
    (shard, n, t0.elapsed())
}

/// Flush every shard for persistence; returns the documents they hold.
async fn flush_shards(security: &ToolClient, node_addrs: &[String]) -> u64 {
    let mut documents = 0;
    for (shard, addr) in node_addrs.iter().enumerate() {
        let mut client = NodeServiceClient::new(security.connect(addr).await.unwrap());
        let flushed = client.flush(FlushRequest {}).await.unwrap().into_inner();
        assert!(flushed.written);
        eprintln!(
            "shard {shard}: flushed {} vectors + {} docs",
            flushed.num_vectors, flushed.num_documents
        );
        documents += flushed.num_documents;
    }
    documents
}

/// Sample hybrid cascade queries: the first, middle and last chunk's text
/// and vector, with the top hit's lineage and text.
async fn sample_queries(
    security: &ToolClient,
    coordinator: &CoordinatorServiceImpl,
    node_addrs: &[String],
    joined: &Joined,
) -> Result<(), Box<dyn std::error::Error>> {
    let m = joined.len();
    let spec = analysis_spec();
    let probes = [0usize, m / 2, m - 1];
    for probe in probes {
        let (chunk, vector) = &joined[probe];
        println!(
            "\n=== query (chunk {}, opinion {}, cluster {}): {:?}",
            chunk.chunk_id,
            chunk.opinion_id,
            chunk.cluster_id,
            &chunk.text[..chunk.text.len().min(120)]
        );
        let req = HybridSearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::security::embedding_model_flag()?,
            text: chunk.text.clone(),
            vector: vector.to_vec(),
            analysis: Some(spec.clone()),
            ..Default::default()
        };
        let filters = Default::default();
        let query = CascadeQuery::from_request("court", &req, 5, 0.0, &filters)?;
        let hits = coordinator.fanout_cascade_context(query).await?.0;
        for hit in &hits {
            println!(
                "  #{} doc {:>7} (shard {}) vector {:.4}  bm25 {:.4}",
                hit.rank, hit.doc_id, hit.shard, hit.vector_score, hit.bm25_score
            );
        }
        if let Some(top) = hits.first() {
            let owner = node_addrs[top.shard as usize].clone();
            print_top_document(security, &owner, top.doc_id).await?;
        }
    }
    Ok(())
}

/// Print document `doc_id`'s lineage and the start of its text, as the
/// node at `owner` stores them.
async fn print_top_document(
    security: &ToolClient,
    owner: &str,
    doc_id: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut client = NodeServiceClient::new(security.connect(owner).await.unwrap());
    let docs = client
        .get_documents(GetDocumentsRequest {
            doc_ids: vec![doc_id],
            ..Default::default()
        })
        .await?
        .into_inner();
    if let Some(doc) = docs.documents.first() {
        let lineage = doc
            .lineage
            .as_ref()
            .map(|l| {
                format!(
                    "opinion {} cluster {} span {}..{}",
                    l.parent_id, l.group_id, l.span_start, l.span_end
                )
            })
            .unwrap_or_default();
        println!("  top doc {}: {}", doc_id, lineage);
        println!("  top text: {:?}", &doc.text[..doc.text.len().min(160)]);
    }
    Ok(())
}
