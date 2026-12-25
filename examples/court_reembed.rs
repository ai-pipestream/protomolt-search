//! Court pipeline: embed every chunk of a chunks file from its own text
//! with the static Model2Vec model, and write an embeddings file in the
//! chunks file's order with its `<output>.model` record beside it.
//!
//! Unlike `court_chunks`, which pools a chunk's vector from its sentences,
//! each vector here is the model run on exactly the text the chunk's
//! document stores. A chunk the model has no vector for stops the run with
//! its name; nothing is made up in its place.
//!
//! ```text
//! court_reembed --chunks=/work/court-corpus/inputs-v10/archive/chunks.ndjson \
//!     --output=/work/court-corpus/inputs-v11/archive/embeddings.bin \
//!     --model-dir=/work/court-corpus/models/minilm-l6-v2-static \
//!     --model-name=model2vec/all-MiniLM-L6-v2@1110a243-pca256 --threads=28
//! ```
//!
//! The output is written as `<output>.partial` and renamed when complete;
//! an existing output or record is refused, never overwritten.

use std::path::{Path, PathBuf};
use std::time::Instant;

use pipestream_search::demo::court::{self, Chunk, EmbeddingWriter, Provenance};
use protomolt_embedder::StaticEmbedder;

/// Chunks embedded together before their vectors are written.
const BATCH: usize = 65_536;

fn required(key: &str) -> Result<String, String> {
    let prefix = format!("--{key}=");
    std::env::args()
        .find_map(|a| a.strip_prefix(&prefix).map(str::to_string))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("--{key}=<value> is required"))
}

fn sha256_of(path: &Path) -> Result<String, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(turbo_sha256::sha256(&bytes).to_hex())
}

fn refuse_existing(path: &Path) -> Result<(), String> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Err(format!(
            "{} exists; refusing to overwrite it",
            path.display()
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let chunks_path = PathBuf::from(required("chunks")?);
    let output = PathBuf::from(required("output")?);
    let model_dir = PathBuf::from(required("model-dir")?);
    let model = required("model-name")?;
    let threads: usize = required("threads")?
        .parse()
        .map_err(|e| format!("--threads: {e}"))?;
    refuse_existing(&output)?;
    refuse_existing(&Provenance::path_for(&output))?;
    let mut partial = output.clone().into_os_string();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    refuse_existing(&partial)?;

    // Hashed before the run, not after its hours: these are the files the
    // vectors are made with.
    let safetensors_sha256 = sha256_of(&model_dir.join("model.safetensors"))?;
    let tokenizer_sha256 = sha256_of(&model_dir.join("tokenizer.json"))?;
    let embedder = StaticEmbedder::load(&model_dir)?;
    let dim = embedder.dim();
    let embed = |text: &str| embedder.embed(text);
    eprintln!(
        "model {model}: dim {dim}, {} rows, {threads} threads",
        embedder.rows()
    );

    let t0 = Instant::now();
    let file = std::fs::File::create_new(&partial)?;
    let mut writer = EmbeddingWriter::create(file, dim as u32)?;
    let mut batch: Vec<Chunk> = Vec::with_capacity(BATCH);
    let mut records = 0u64;
    for chunk in court::read_chunks(&chunks_path)? {
        batch.push(chunk?);
        if batch.len() == BATCH {
            records += write_batch(&mut writer, &embed, &model, dim, &batch, threads)?;
            batch.clear();
            let secs = t0.elapsed().as_secs_f64();
            eprintln!(
                "{records} chunks in {secs:.0}s ({:.0}/s)",
                records as f64 / secs
            );
        }
    }
    records += write_batch(&mut writer, &embed, &model, dim, &batch, threads)?;
    writer.finish()?;
    // The record goes first: an output without one would be ingested under
    // any model name.
    Provenance {
        model,
        dims: dim as u32,
        records,
        safetensors_sha256,
        tokenizer_sha256,
    }
    .write(&output)?;
    std::fs::rename(&partial, &output)?;
    eprintln!(
        "{records} chunks embedded into {} in {:?}",
        output.display(),
        t0.elapsed()
    );
    Ok(())
}

fn write_batch<W: std::io::Write>(
    writer: &mut EmbeddingWriter<W>,
    embed: court::Embed<'_>,
    model: &str,
    dim: usize,
    batch: &[Chunk],
    threads: usize,
) -> Result<u64, Box<dyn std::error::Error>> {
    let vectors = court::embed_batch(embed, model, dim, batch, threads)?;
    for (chunk, vector) in batch.iter().zip(&vectors) {
        writer.write(chunk.opinion_id, chunk.ordinal, vector)?;
    }
    Ok(batch.len() as u64)
}
