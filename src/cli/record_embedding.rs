//! `record-embedding`: write into a stopped shard built before shards
//! recorded it the embedding its vectors came from.

use pipestream_search::pb::VectorEmbedding;
use pipestream_search::segments::{record_embedding_offline, RecordedEmbedding};

const USAGE: &str = "usage: record-embedding --index=PATH --model=NAME --dims=N \
     --similarity=dot_product|max_inner_product|cosine --normalize=true|false\n\
     Every value is required and is written as given: nothing here can tell whether it names \
     the model that made the vectors, and a wrong name makes later answers wrong without any \
     sign. Stop the node first; run the same command on every copy of the shard.";

/// Record the embedding the operator names in the shard at `--index`.
pub(crate) fn record_embedding_command(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let (mut index, mut model, mut dims, mut similarity, mut normalize) =
        (None, None, None, None, None);
    for arg in args {
        let Some((key, value)) = arg.split_once('=') else {
            return Err(
                format!("record-embedding takes --key=value arguments, not {arg:?}").into(),
            );
        };
        match key {
            "--index" => index = Some(std::path::PathBuf::from(value)),
            "--model" => model = Some(value.to_string()),
            "--dims" => dims = Some(value.parse::<u32>().map_err(|e| format!("{key}: {e}"))?),
            "--similarity" => {
                similarity = Some(pipestream_search::config::embedding_similarity(value, key)?)
            }
            "--normalize" => {
                normalize = Some(match value {
                    "true" => true,
                    "false" => false,
                    other => {
                        return Err(format!("--normalize takes true or false, not {other:?}").into())
                    }
                })
            }
            other => return Err(format!("record-embedding has no argument {other}").into()),
        }
    }
    let (Some(index), Some(model), Some(dims), Some(similarity), Some(normalize)) =
        (index, model, dims, similarity, normalize)
    else {
        return Err(USAGE.into());
    };
    let embedding = VectorEmbedding {
        model,
        dims,
        similarity: similarity as i32,
        normalize,
    };
    let described = pipestream_search::mapped_vector::describe(&embedding);
    match record_embedding_offline(&index, &embedding)? {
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
    Ok(())
}
