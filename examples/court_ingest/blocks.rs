//! The remote path's blocks: walk the chunks file and the embeddings file
//! in lock step and send each block's documents, then the same rows'
//! vectors with their spans.

use super::*;

/// One block of documents, the same rows' vectors, and each vector's span
/// of its document's text.
type Block = (Vec<AddDocumentsRequest>, Vec<f32>, Vec<OffsetSpan>);

/// Documents and vectors in blocks: each block's documents, then the
/// same rows' vectors, before the next block. Ids and slots align 1:1
/// within a block, and on the segment layout a tail that holds both
/// seals only when the two agree, so the block is the longest a seal
/// ever waits. The reader walks the chunks file and the embeddings block
/// in lock step, asserting key equality at every position; both files
/// were written in the same order, so that equality IS the join.
pub(super) async fn send_blocks(
    plan: &Plan,
    client: &mut NodeServiceClient<pipestream_search::http2::Channel>,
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
        skip: plan.skip.clone(),
    };
    let feeder = tokio::task::spawn_blocking(move || feed_blocks(feed, btx));
    let mut added_docs = done;
    let mut added_vectors = done;
    let mut next_report = (done / 100_000 + 1) * 100_000;
    while let Some((docs, vectors, spans)) = brx.recv().await {
        let rows = docs.len();
        send_block(client, shard, docs, (vectors, spans), (dim, &plan.model)).await?;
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

/// Send one block: its documents, then its vectors with their spans in
/// batches of 512, each checked for the count the node added.
async fn send_block(
    client: &mut NodeServiceClient<pipestream_search::http2::Channel>,
    shard: usize,
    docs: Vec<AddDocumentsRequest>,
    (vectors, spans): (Vec<f32>, Vec<OffsetSpan>),
    (dim, model): (usize, &str),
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
    let mut batches = court::vector_batches(&vectors, &spans, dim, 512, model)?;
    batches[0].first_row = response.first_row;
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
    /// The chunks every row position leaves out.
    skip: Option<court::SkipList>,
}

/// The two files must hold the same (opinion, ordinal) at file row
/// `position`: the embedding is not that chunk's otherwise.
pub(super) fn check_pair(
    shard: usize,
    position: usize,
    chunk: &Chunk,
    key: (u64, u32),
) -> Result<(), String> {
    if key == (chunk.opinion_id, chunk.ordinal) {
        return Ok(());
    }
    Err(format!(
        "chunk/embedding order mismatch at shard {shard} position {position}: \
         chunk ({}, {}), embedding ({}, {})",
        chunk.opinion_id, chunk.ordinal, key.0, key.1
    ))
}

/// Walk the chunks file, without the chunks the skip list leaves out, and
/// the embeddings file in lock step from `first_row` to `end` and send
/// blocks of `block_rows` documents with their vectors.
fn feed_blocks(feed: Feed, btx: mpsc::Sender<Block>) -> Result<(), String> {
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
        skip,
    } = feed;
    let spec = analysis_spec();
    let mut emb =
        EmbBlock::open(&embeddings_path, first_row as u64, dim).map_err(|e| e.to_string())?;
    let file = std::fs::File::open(&chunks_path).map_err(|e| e.to_string())?;
    let mut sent = 0usize;
    let mut docs: Vec<AddDocumentsRequest> = Vec::with_capacity(block_rows);
    let mut vectors: Vec<f32> = Vec::with_capacity(block_rows * dim);
    let mut spans: Vec<OffsetSpan> = Vec::with_capacity(block_rows);
    for (i, line) in court::kept_lines(std::io::BufReader::new(file), skip.as_ref()).enumerate() {
        if i < first_row {
            line?;
            continue;
        }
        if i >= end {
            break;
        }
        let line = line?;
        let chunk: Chunk = serde_json::from_str(&line).map_err(|e| e.to_string())?;
        let (key, vector) = emb.next_record().map_err(|e| e.to_string())?;
        check_pair(shard, i, &chunk, key)?;
        spans.push(court::whole_body_span(chunk.chunk_id, &chunk.text)?);
        docs.push(document(chunk, &spec, &columns));
        vectors.extend(vector);
        sent += 1;
        if docs.len() == block_rows {
            btx.blocking_send((
                std::mem::replace(&mut docs, Vec::with_capacity(block_rows)),
                std::mem::replace(&mut vectors, Vec::with_capacity(block_rows * dim)),
                std::mem::replace(&mut spans, Vec::with_capacity(block_rows)),
            ))
            .map_err(|e| e.to_string())?;
        }
    }
    if !docs.is_empty() {
        btx.blocking_send((docs, vectors, spans))
            .map_err(|e| e.to_string())?;
    }
    if sent != expected {
        return Err(format!("shard {shard}: sent {sent} of {expected} rows"));
    }
    Ok(())
}
