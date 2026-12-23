//! The embedding a shard's vector field holds: stated by the
//! operator, never defaulted.
//!
//! The four values come from `--vector-embedding-model`,
//! `--vector-embedding-dims`, `--vector-embedding-similarity` and
//! `--vector-embedding-normalize` (or a `[vector_embedding]` table), which
//! every shard takes unless its `[[shards]]` entry has its own
//! `vector_embedding` table. A shard with none is a configuration error.

use serde::Deserialize;

use super::file::FileConfig;
use super::option::Options;
use crate::pb::{VectorEmbedding, VectorEmbeddingSimilarity as Similarity};

/// A `vector_embedding` table in the TOML file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FileEmbedding {
    pub(super) model: String,
    pub(super) dims: u32,
    pub(super) similarity: String,
    pub(super) normalize: bool,
}

const FLAGS: [&str; 4] = [
    "vector-embedding-model",
    "vector-embedding-dims",
    "vector-embedding-similarity",
    "vector-embedding-normalize",
];

/// `dot_product`, `max_inner_product` or `cosine`, spelled exactly.
pub(crate) fn similarity(text: &str, at: &str) -> Result<Similarity, String> {
    match text {
        "dot_product" => Ok(Similarity::DotProduct),
        "max_inner_product" => Ok(Similarity::MaxInnerProduct),
        "cosine" => Ok(Similarity::Cosine),
        other => Err(format!(
            "{at}: vector embedding similarity {other:?} is not one of dot_product, \
             max_inner_product, cosine"
        )),
    }
}

fn checked(embedding: VectorEmbedding, at: &str) -> Result<VectorEmbedding, String> {
    crate::mapped_vector::check_embedding(&embedding).map_err(|error| format!("{at}: {error}"))?;
    Ok(embedding)
}

fn from_file(table: &FileEmbedding, at: &str) -> Result<VectorEmbedding, String> {
    checked(
        VectorEmbedding {
            model: table.model.clone(),
            dims: table.dims,
            similarity: similarity(&table.similarity, at)? as i32,
            normalize: table.normalize,
        },
        at,
    )
}

/// The process-wide embedding: all four flags, the file's table, or
/// neither. Some flags without the others is an error, as is a flag set
/// over a file table, since a half-stated embedding has no meaning.
pub(super) fn process_embedding(
    o: Options,
    file: &FileConfig,
) -> Result<Option<VectorEmbedding>, String> {
    let given: Vec<&str> = FLAGS
        .into_iter()
        .filter(|flag| o.text(flag, None).is_some())
        .collect();
    if given.is_empty() {
        return file
            .vector_embedding
            .as_ref()
            .map(|table| from_file(table, "vector_embedding"))
            .transpose();
    }
    if given.len() != FLAGS.len() {
        return Err(format!(
            "the vector embedding takes all of --{} together; got only --{}",
            FLAGS.join(", --"),
            given.join(", --")
        ));
    }
    if file.vector_embedding.is_some() {
        return Err(
            "the vector embedding is stated twice: the file's vector_embedding table and the \
             --vector-embedding-* flags; state it one way"
                .to_string(),
        );
    }
    let at = "--vector-embedding-*";
    let model = o.text(FLAGS[0], None).unwrap_or_default();
    let dims = o.value::<u32>(FLAGS[1], None)?.unwrap_or_default();
    let similarity = similarity(&o.text(FLAGS[2], None).unwrap_or_default(), at)?;
    let normalize = match o.text(FLAGS[3], None).as_deref() {
        Some("true") => true,
        Some("false") => false,
        other => {
            return Err(format!(
                "--vector-embedding-normalize takes true or false, got {other:?}"
            ))
        }
    };
    checked(
        VectorEmbedding {
            model,
            dims,
            similarity: similarity as i32,
            normalize,
        },
        at,
    )
    .map(Some)
}

/// The embedding a shard states: its own table, else the process-wide one.
pub(super) fn shard_embedding(
    own: Option<&FileEmbedding>,
    process: Option<&VectorEmbedding>,
    at: &str,
) -> Result<VectorEmbedding, String> {
    if let Some(table) = own {
        return from_file(table, &format!("{at}.vector_embedding"));
    }
    process.cloned().ok_or_else(|| {
        format!(
            "{at}: a shard states the embedding its vector field holds: \
             --vector-embedding-model, --vector-embedding-dims, \
             --vector-embedding-similarity and --vector-embedding-normalize \
             (or a vector_embedding table); there is no default"
        )
    })
}
