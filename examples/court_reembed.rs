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
//!
//! `--check-report=<path>` in place of `--output` writes no vectors: it
//! embeds every chunk, writes one line per chunk without a usable vector to
//! the report, and prints the count with the first samples, so a bad chunk
//! is found before a real run instead of stopping one.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

use pipestream_search::demo::court::{self, Chunk, EmbeddingWriter, Provenance};
use protomolt_embedder::StaticEmbedder;

/// Chunks embedded together before their vectors are written.
const BATCH: usize = 65_536;
/// Unusable chunks a check prints; the report lists all of them.
const SAMPLES: u64 = 20;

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

/// Where a file is written until it is complete: `<path>.partial`, which must
/// not exist yet.
fn partial_of(path: &Path) -> Result<PathBuf, String> {
    let mut partial = path.as_os_str().to_owned();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    refuse_existing(&partial)?;
    Ok(partial)
}

/// What every run needs: the chunks, the model and the threads.
struct Run {
    chunks_path: PathBuf,
    model_dir: PathBuf,
    model: String,
    threads: usize,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run = Run {
        chunks_path: PathBuf::from(required("chunks")?),
        model_dir: PathBuf::from(required("model-dir")?),
        model: required("model-name")?,
        threads: required("threads")?
            .parse()
            .map_err(|e| format!("--threads: {e}"))?,
    };
    let embedder = StaticEmbedder::load(&run.model_dir)?;
    eprintln!(
        "model {}: dim {}, {} rows, {} threads",
        run.model,
        embedder.dim(),
        embedder.rows(),
        run.threads
    );
    match (required("check-report"), required("output")) {
        (Ok(_), Ok(_)) => Err("--check-report writes no vectors; drop --output".into()),
        (Ok(report), Err(_)) => check(&run, &embedder, Path::new(&report)),
        (Err(_), output) => embed_all(&run, &embedder, PathBuf::from(output?)),
    }
}

/// Embed every chunk into `output` and record the model beside it.
fn embed_all(
    run: &Run,
    embedder: &StaticEmbedder,
    output: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    refuse_existing(&output)?;
    refuse_existing(&Provenance::path_for(&output))?;
    let partial = partial_of(&output)?;
    // Hashed before the run, not after its hours: these are the files the
    // vectors are made with.
    let safetensors_sha256 = sha256_of(&run.model_dir.join("model.safetensors"))?;
    let tokenizer_sha256 = sha256_of(&run.model_dir.join("tokenizer.json"))?;
    let dim = embedder.dim();
    let embed = |text: &str| embedder.embed(text);

    let t0 = Instant::now();
    let file = std::fs::File::create_new(&partial)?;
    let mut writer = EmbeddingWriter::create(file, dim as u32)?;
    let mut records = 0u64;
    for_each_batch(&run.chunks_path, t0, |batch| {
        records += write_batch(&mut writer, &embed, &run.model, dim, batch, run.threads)?;
        Ok(records)
    })?;
    writer.finish()?;
    // The record goes first: an output without one would be ingested under
    // any model name.
    Provenance {
        model: run.model.clone(),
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

/// Embed every chunk, keep no vector, and list each chunk without a usable
/// one in `report`, which appears when every chunk was checked: a list that
/// stops where a run died would pass for the whole one.
fn check(
    run: &Run,
    embedder: &StaticEmbedder,
    report: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    refuse_existing(report)?;
    let embed = |text: &str| embedder.embed(text);
    let partial = partial_of(report)?;
    let mut out = std::io::BufWriter::new(std::fs::File::create_new(&partial)?);
    let (mut checked, mut unusable) = (0u64, 0u64);
    let t0 = Instant::now();
    for_each_batch(&run.chunks_path, t0, |batch| {
        for error in court::unusable_chunks(&embed, &run.model, embedder.dim(), batch, run.threads)?
        {
            if unusable < SAMPLES {
                eprintln!("unusable: {error}");
            }
            writeln!(out, "{error}")?;
            unusable += 1;
        }
        checked += batch.len() as u64;
        Ok(checked)
    })?;
    out.flush()?;
    std::fs::rename(&partial, report)?;
    eprintln!(
        "{unusable} of {checked} chunks have no usable vector under {}; listed in {} ({:?})",
        run.model,
        report.display(),
        t0.elapsed()
    );
    Ok(())
}

/// Read `chunks_path` in batches of [`BATCH`] and hand each to `each`, which
/// returns the running count for the progress line.
fn for_each_batch(
    chunks_path: &Path,
    t0: Instant,
    mut each: impl FnMut(&[Chunk]) -> Result<u64, Box<dyn std::error::Error>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut batch: Vec<Chunk> = Vec::with_capacity(BATCH);
    for chunk in court::read_chunks(chunks_path)? {
        batch.push(chunk?);
        if batch.len() == BATCH {
            let done = each(&batch)?;
            batch.clear();
            let secs = t0.elapsed().as_secs_f64();
            eprintln!("{done} chunks in {secs:.0}s ({:.0}/s)", done as f64 / secs);
        }
    }
    if !batch.is_empty() {
        each(&batch)?;
    }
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
