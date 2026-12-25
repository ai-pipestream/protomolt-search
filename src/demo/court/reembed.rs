//! Embedding each court chunk from its own text, and the record of which
//! model made an embeddings file.
//!
//! A chunk's stored vector must come from exactly the text the chunk's
//! document stores, so a search hit can be checked against its source. The
//! embedding here is the model run on the whole chunk text; nothing is
//! pooled from parts and no vector is made up for a chunk the model has none
//! for.

use std::path::{Path, PathBuf};

use super::{check_vector, Chunk, Skipped};

/// The embed call: text in, the model's vector or `None` when the model has
/// none for that text.
pub type Embed<'a> = &'a (dyn Fn(&str) -> Option<Vec<f32>> + Sync);

/// What made an embeddings file: the model, the width, how many records it
/// holds, and the digests of the model files. Kept beside the file as
/// `<embeddings>.model`, one `key value` line per field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Provenance {
    /// The embedding model id the vectors field is bound to.
    pub model: String,
    pub dims: u32,
    pub records: u64,
    /// Lowercase hex SHA-256 of the model's `model.safetensors`.
    pub safetensors_sha256: String,
    /// Lowercase hex SHA-256 of the model's `tokenizer.json`.
    pub tokenizer_sha256: String,
    /// The chunks a skip list left out, when one did.
    pub skipped: Option<Skipped>,
}

const KEYS: [&str; 7] = [
    "model",
    "dims",
    "records",
    "safetensors_sha256",
    "tokenizer_sha256",
    "skipped",
    "skip_list_sha256",
];

impl Provenance {
    /// Where the record of `embeddings` lives.
    pub fn path_for(embeddings: &Path) -> PathBuf {
        let mut name = embeddings.as_os_str().to_owned();
        name.push(".model");
        PathBuf::from(name)
    }

    pub fn to_text(&self) -> String {
        let mut text = format!(
            "model {}\ndims {}\nrecords {}\nsafetensors_sha256 {}\ntokenizer_sha256 {}\n",
            self.model, self.dims, self.records, self.safetensors_sha256, self.tokenizer_sha256
        );
        if let Some(skipped) = &self.skipped {
            text.push_str(&format!(
                "skipped {}\nskip_list_sha256 {}\n",
                skipped.count, skipped.sha256
            ));
        }
        text
    }

    /// Parse a record. Every key must appear exactly once with a value, and
    /// no other key may appear; `skipped` and `skip_list_sha256` appear
    /// together or not at all.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut values: [Option<&str>; 7] = [None; 7];
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            let (key, value) = line
                .split_once(' ')
                .ok_or_else(|| format!("line {line:?} is not `key value`"))?;
            let value = value.trim();
            let slot = KEYS
                .iter()
                .position(|known| *known == key)
                .ok_or_else(|| format!("unknown key {key:?}"))?;
            if value.is_empty() {
                return Err(format!("{key} has no value"));
            }
            if values[slot].replace(value).is_some() {
                return Err(format!("{key} appears more than once"));
            }
        }
        let take = |slot: usize| values[slot].ok_or_else(|| format!("{} is missing", KEYS[slot]));
        let number = |slot: usize| -> Result<u64, String> {
            take(slot)?
                .parse()
                .map_err(|e| format!("{}: {e}", KEYS[slot]))
        };
        let dims = u32::try_from(number(1)?).map_err(|e| format!("dims: {e}"))?;
        Ok(Self {
            model: take(0)?.to_string(),
            dims,
            records: number(2)?,
            safetensors_sha256: digest(take(3)?, KEYS[3])?,
            tokenizer_sha256: digest(take(4)?, KEYS[4])?,
            skipped: match (values[5], values[6]) {
                (None, None) => None,
                (Some(_), Some(sha256)) => Some(Skipped {
                    count: number(5)?,
                    sha256: digest(sha256, KEYS[6])?,
                }),
                _ => return Err("skipped and skip_list_sha256 go together".to_string()),
            },
        })
    }

    /// Write the record of `embeddings` through a temporary file, so a
    /// reader never sees half of it.
    pub fn write(&self, embeddings: &Path) -> std::io::Result<()> {
        let path = Self::path_for(embeddings);
        let mut partial = path.clone().into_os_string();
        partial.push(".partial");
        std::fs::write(&partial, self.to_text())?;
        std::fs::rename(&partial, &path)
    }

    /// The record of `embeddings`, or `None` when the file has none.
    pub fn read(embeddings: &Path) -> Result<Option<Self>, String> {
        let path = Self::path_for(embeddings);
        match std::fs::read_to_string(&path) {
            Ok(text) => Self::parse(&text)
                .map(Some)
                .map_err(|e| format!("{}: {e}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }
}

fn digest(value: &str, key: &str) -> Result<String, String> {
    let hex = value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    if hex {
        Ok(value.to_string())
    } else {
        Err(format!("{key} {value:?} is not 64 lowercase hex digits"))
    }
}

/// The checked vector of `chunk`'s whole text. A chunk the model gives no
/// vector for, or a result that is not a usable vector, fails naming the
/// chunk and the model.
pub fn embed_chunk(
    embed: Embed<'_>,
    model: &str,
    dim: usize,
    chunk: &Chunk,
) -> Result<Vec<f32>, String> {
    let named = |why: String| {
        format!(
            "chunk {} (opinion {}, ordinal {}, bytes {}..{}) under {model}: {why}",
            chunk.chunk_id, chunk.opinion_id, chunk.ordinal, chunk.span_start, chunk.span_end
        )
    };
    let vector =
        embed(&chunk.text).ok_or_else(|| named("the model gave no vector for its text".into()))?;
    check_vector(&vector, dim).map_err(named)?;
    Ok(vector)
}

/// [`embed_chunk`] over `chunks` on `threads` threads, in input order. On a
/// failure the error of the first failing chunk in input order is returned.
pub fn embed_batch(
    embed: Embed<'_>,
    model: &str,
    dim: usize,
    chunks: &[Chunk],
    threads: usize,
) -> Result<Vec<Vec<f32>>, String> {
    embed_each(embed, model, dim, chunks, threads)?
        .into_iter()
        .collect()
}

/// The error of every chunk in `chunks` the model gives no usable vector
/// for, in input order; empty when all of them have one.
pub fn unusable_chunks(
    embed: Embed<'_>,
    model: &str,
    dim: usize,
    chunks: &[Chunk],
    threads: usize,
) -> Result<Vec<String>, String> {
    Ok(embed_each(embed, model, dim, chunks, threads)?
        .into_iter()
        .filter_map(Result::err)
        .collect())
}

/// [`embed_chunk`] of each chunk, in input order, on `threads` threads.
fn embed_each(
    embed: Embed<'_>,
    model: &str,
    dim: usize,
    chunks: &[Chunk],
    threads: usize,
) -> Result<Vec<Result<Vec<f32>, String>>, String> {
    if threads == 0 {
        return Err("at least one thread is needed".to_string());
    }
    let per = chunks.len().div_ceil(threads).max(1);
    let parts: Vec<Vec<Result<Vec<f32>, String>>> = std::thread::scope(|scope| {
        let handles: Vec<_> = chunks
            .chunks(per)
            .map(|part| {
                scope.spawn(move || {
                    part.iter()
                        .map(|chunk| embed_chunk(embed, model, dim, chunk))
                        .collect()
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("an embedding thread panicked"))
            .collect()
    });
    Ok(parts.into_iter().flatten().collect())
}
