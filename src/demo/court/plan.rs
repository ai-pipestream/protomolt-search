//! Chunk planning for the static-embedding path and the pooling of
//! per-block vectors.

use super::{tokens_in, Span};

/// Where a chunk's vector comes from in the static-embedding path.
///
/// The chunk's span is the text its vector was computed from. For
/// `Blocks` that vector is pooled from the blocks' vectors, not one model
/// run over the span text (see [`pool_block_vectors`]); for `SoloPiece` it
/// is one model run over exactly the span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkSource {
    /// Whole blocks (inclusive range of sentence/block indices): the
    /// chunk vector is the token-weighted pool of the blocks' vectors.
    Blocks {
        /// First block index.
        first: usize,
        /// Last block index (inclusive).
        last: usize,
    },
    /// A piece of one oversized block: embed the span solo (the block's
    /// own pool does not exist at this granularity).
    SoloPiece,
}

/// One planned chunk: its span and how to compute its vector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkPlan {
    /// The chunk span in original-text UTF-8 bytes.
    pub span: Span,
    /// How the chunk's embedding is derived.
    pub source: ChunkSource,
}

/// Plan chunks for the static-embedding path: pack whole blocks
/// (newline-delimited "sentences") up to `target_tokens`; a block larger
/// than `hard_cap_tokens` is split at its own token boundaries into
/// SoloPiece chunks. The contiguity invariant is identical to
/// [`assemble_chunks`]: spans are contiguous and gap-free, so
/// concatenated chunk texts reproduce the original byte-for-byte.
///
/// Block indices in the plan refer to `sentences` order, for pairing
/// with the sidecar's per-block embeddings.
///
/// [`assemble_chunks`]: super::assemble_chunks
pub fn plan_chunks(
    text: &str,
    sentences: &[Span],
    tokens: &[Span],
    target_tokens: usize,
    hard_cap_tokens: usize,
) -> Vec<ChunkPlan> {
    let text_len = text.len() as u32;
    if text_len == 0 {
        return Vec::new();
    }
    let target = target_tokens.max(1);
    let cap = hard_cap_tokens.max(1);
    let mut plans: Vec<ChunkPlan> = Vec::new();

    let mut cur_start = 0u32;
    let mut cur_first = 0usize;
    let mut cur_tokens = 0usize;

    let blocks: Vec<Span> = sentences
        .iter()
        .copied()
        .filter(|s| s.end.min(text_len) > s.start)
        .collect();

    for (i, block) in blocks.iter().enumerate() {
        let b_end = block.end.min(text_len);
        let b_tokens = tokens_in(tokens, block.start, b_end);
        let next_start = blocks.get(i + 1).map(|s| s.start).unwrap_or(text_len);

        if b_tokens > cap {
            // Close the current chunk, then split the oversized block at
            // token boundaries.
            if cur_start < block.start {
                plans.push(blocks_plan(cur_start, block.start, cur_first, i - 1));
            }
            let oversized = Span {
                start: block.start,
                end: b_end,
            };
            push_solo_pieces(&mut plans, tokens, oversized, next_start, cap);
            cur_start = next_start;
            cur_first = i + 1;
            cur_tokens = 0;
        } else if cur_tokens + b_tokens > target && cur_start < block.start {
            plans.push(blocks_plan(cur_start, block.start, cur_first, i - 1));
            cur_start = block.start;
            cur_first = i;
            cur_tokens = b_tokens;
        } else {
            cur_tokens += b_tokens;
        }
    }
    if cur_start < text_len {
        let source = if blocks.is_empty() {
            ChunkSource::SoloPiece
        } else {
            ChunkSource::Blocks {
                first: cur_first,
                last: blocks.len() - 1,
            }
        };
        plans.push(ChunkPlan {
            span: Span {
                start: cur_start,
                end: text_len,
            },
            source,
        });
    }
    plans
}

/// The plan for whole blocks `first..=last` spanning `[start, end)`.
fn blocks_plan(start: u32, end: u32, first: usize, last: usize) -> ChunkPlan {
    ChunkPlan {
        span: Span { start, end },
        source: ChunkSource::Blocks { first, last },
    }
}

/// Splits the oversized `block` at its own token boundaries, `cap` tokens
/// per piece. The last piece extends to `next_start` (the next block's
/// start, or the text end) to keep contiguity.
fn push_solo_pieces(
    plans: &mut Vec<ChunkPlan>,
    tokens: &[Span],
    block: Span,
    next_start: u32,
    cap: usize,
) {
    let block_tokens: Vec<Span> = tokens
        .iter()
        .filter(|t| t.start >= block.start && t.start < block.end)
        .copied()
        .collect();
    let mut piece_start = block.start;
    for window in block_tokens.chunks(cap) {
        let piece_end = if window.len() == cap {
            block_tokens
                .iter()
                .find(|t| t.start >= window[window.len() - 1].end)
                .map(|t| t.start)
                .unwrap_or(next_start)
        } else {
            next_start
        };
        if piece_end > piece_start {
            plans.push(ChunkPlan {
                span: Span {
                    start: piece_start,
                    end: piece_end,
                },
                source: ChunkSource::SoloPiece,
            });
        }
        piece_start = piece_end;
    }
}

/// Token-weighted mean of per-block static embeddings, L2-normalized.
///
/// NOT the model's embedding of the chunk text. A chunk vector built here
/// is a pool of its blocks' vectors, and it differs from embedding the
/// whole chunk for two reasons:
///
/// - each block vector is already L2-normalized (the model pipeline ends
///   in a `Normalize` stage), so a block's own length no longer weighs in
///   as its token mean would;
/// - the weights are the analyzer's token counts (whitespace tokens in
///   `court_chunks`), while the table averages WordPiece pieces, which
///   are more numerous and not proportional to them.
///
/// On the court corpus a direct whole-chunk embedding agrees with these
/// pooled vectors at a median cosine of 0.941 over the first 200 chunks
/// (2026-12-23), and at 0.95 over 500 chunks in an earlier
/// `--verify-pooling` run (see the README's pooling note). A chunk's span
/// is therefore the text its vector was computed from, pooled from the
/// blocks inside it; it is not the input of one model run.
///
/// The result is L2-NORMALIZED: turbovec scores true dot products (not
/// cosines), so an unnormalized mean would score `||v||^2` against
/// itself instead of ~1.
pub fn pool_block_vectors(weighted: &[(&[f32], u32)], dim: usize) -> Vec<f32> {
    let mut out = vec![0.0f64; dim];
    let mut total = 0u64;
    for &(vector, weight) in weighted {
        debug_assert_eq!(vector.len(), dim);
        for (o, &v) in out.iter_mut().zip(vector.iter()) {
            *o += f64::from(v) * f64::from(weight);
        }
        total += u64::from(weight);
    }
    if total > 0 {
        for o in out.iter_mut() {
            *o /= total as f64;
        }
    }
    let norm = out.iter().map(|v| v * v).sum::<f64>().sqrt();
    if norm > 0.0 {
        for o in out.iter_mut() {
            *o /= norm;
        }
    }
    out.iter().map(|&v| v as f32).collect()
}

/// Check that `vector` is usable as a stored embedding: `dim` components,
/// all finite, not all zero (a zero vector has no direction, so cosine
/// similarity is undefined for it).
pub fn check_vector(vector: &[f32], dim: usize) -> Result<(), String> {
    if vector.len() != dim {
        return Err(format!(
            "the vector has {} components, not {dim}",
            vector.len()
        ));
    }
    if let Some((i, v)) = vector.iter().enumerate().find(|(_, v)| !v.is_finite()) {
        return Err(format!("component {i} of the vector is {v}"));
    }
    if vector.iter().all(|&v| v == 0.0) {
        return Err("every component of the vector is zero".to_string());
    }
    Ok(())
}

/// Cosine similarity (pooling-agreement checks).
pub fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        dot += f64::from(x) * f64::from(y);
        na += f64::from(x) * f64::from(x);
        nb += f64::from(y) * f64::from(y);
    }
    if na == 0.0 || nb == 0.0 {
        return 0.0;
    }
    dot / (na.sqrt() * nb.sqrt())
}
