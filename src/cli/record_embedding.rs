//! `record-embedding`: write into a stopped shard built before shards
//! recorded it the embedding its vectors came from.

use std::path::{Path, PathBuf};

use pipestream_search::pb::VectorEmbedding;
use pipestream_search::segments::{record_embedding_offline, OfflineRecord, RecordedEmbedding};

const USAGE: &str = "usage: record-embedding --index=PATH --model=NAME --dims=N \
     --stored-dims=N --similarity=dot_product|max_inner_product|cosine --normalize=true|false\n\
     [--replaces=MODEL]\n\
     --stored-dims is the width of the vectors the shard stores: --dims, or less for \
     shortened vectors. --replaces corrects a record written by hand under MODEL, as long \
     as no node has saved vectors under it since.\n\
     Every value is required and is written as given: nothing here can tell whether it names \
     the model that made the vectors, and a wrong name makes later answers wrong without any \
     sign. Stop the node first; run the same command on every copy of the shard.";

/// What the operator typed, every value of it.
#[derive(Default)]
struct Typed {
    index: Option<PathBuf>,
    model: Option<String>,
    dims: Option<u32>,
    stored_dims: Option<u32>,
    similarity: Option<i32>,
    normalize: Option<bool>,
    replaces: Option<String>,
}

fn width(key: &str, value: &str) -> Result<u32, String> {
    value.parse::<u32>().map_err(|e| format!("{key}: {e}"))
}

fn typed(args: &[String]) -> Result<Typed, String> {
    let mut typed = Typed::default();
    for arg in args {
        let Some((key, value)) = arg.split_once('=') else {
            return Err(format!(
                "record-embedding takes --key=value arguments, not {arg:?}"
            ));
        };
        match key {
            "--index" => typed.index = Some(PathBuf::from(value)),
            "--model" => typed.model = Some(value.to_string()),
            "--dims" => typed.dims = Some(width(key, value)?),
            "--stored-dims" => typed.stored_dims = Some(width(key, value)?),
            "--replaces" => typed.replaces = Some(value.to_string()),
            "--similarity" => {
                let similarity = pipestream_search::config::embedding_similarity(value, key)?;
                typed.similarity = Some(similarity as i32)
            }
            "--normalize" => {
                typed.normalize = Some(match value {
                    "true" => true,
                    "false" => false,
                    other => return Err(format!("--normalize takes true or false, not {other:?}")),
                })
            }
            other => return Err(format!("record-embedding has no argument {other}")),
        }
    }
    Ok(typed)
}

/// Record the embedding the operator names in the shard at `--index`.
pub(crate) fn record_embedding_command(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let Typed {
        index: Some(index),
        model: Some(model),
        dims: Some(dims),
        stored_dims: Some(stored_dims),
        similarity: Some(similarity),
        normalize: Some(normalize),
        replaces,
    } = typed(args)?
    else {
        return Err(USAGE.into());
    };
    let embedding = VectorEmbedding {
        model,
        dims,
        similarity,
        normalize,
    };
    let request = OfflineRecord {
        embedding: &embedding,
        stored_dims,
        proc_root: Path::new("/proc"),
        replaces: replaces.as_deref(),
    };
    let recording = record_embedding_offline(&index, request)?;
    let described = pipestream_search::mapped_vector::describe(&embedding);
    match recording.outcome {
        RecordedEmbedding::Recorded => println!(
            "{} now records {described}; a node opens it only when it states the same",
            index.display()
        ),
        RecordedEmbedding::AlreadyRecorded => {
            println!(
                "{} records {described} already; nothing written",
                index.display()
            )
        }
    }
    if !recording.unseen.0.is_empty() {
        println!(
            "not looked into (none of them runs like a node): {}",
            recording.unseen.0.join(", ")
        );
    }
    Ok(())
}
