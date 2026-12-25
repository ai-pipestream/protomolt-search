//! What a run reads from the source: the chunks it keeps, the chunks its
//! skip list leaves out, and the check that the two add up.

use super::*;

/// The skip list `--skip-list=<path>` names, when it is given.
pub(crate) fn skip_list_arg() -> Result<Option<court::SkipList>, String> {
    let prefix = "--skip-list=";
    match std::env::args().find_map(|a| a.strip_prefix(prefix).map(str::to_string)) {
        None => Ok(None),
        Some(path) if path.trim().is_empty() => Err("--skip-list= has no value".to_string()),
        Some(path) => court::SkipList::read(std::path::Path::new(&path)).map(Some),
    }
}

/// Print the chunks left out and check that the index's rows and the chunks
/// left out add up to the chunks in the source.
pub(crate) fn report_totals(
    list: Option<&court::SkipList>,
    indexed: u64,
    left_out: u64,
    source: u64,
) -> Result<(), String> {
    for (id, why) in list.into_iter().flat_map(court::SkipList::entries) {
        eprintln!("left out: chunk {id}: {why}");
    }
    if indexed + left_out != source {
        return Err(format!(
            "the index holds {indexed} rows and {left_out} chunks were left out, \
             but the source has {source} chunks"
        ));
    }
    eprintln!("{indexed} rows indexed + {left_out} left out = {source} chunks in the source");
    Ok(())
}

/// The rows a run indexes and the chunks the source holds.
#[derive(Clone, Copy)]
pub(crate) struct Corpus {
    pub(crate) rows: usize,
    /// The chunks file's lines when a walk counted them.
    pub(crate) lines: Option<u64>,
    pub(crate) left_out: u64,
}

/// Counts: positional ids == file order, established by the stage-1
/// integrity check (chunk count == embedding count). Vectors-only
/// ingest reads the count straight off the fixed-stride embeddings
/// file instead of walking the chunks file.
/// `--chunk-count=<m>` skips the counting walk, which reads the whole
/// chunks file (a rebuild's N parallel drivers would each pay it to
/// learn the same number). Correctness does not rest on the walk: the
/// doc feeder asserts (opinion_id, ordinal) equality at EVERY position
/// against the embeddings file, and each shard asserts it sent exactly
/// its share, so a wrong count cannot silently mis-join — it fails the
/// ingest. The plan stage prints the count to pass here.
///
/// With a skip list the count is of the chunks kept; the walk also counts the
/// chunks left out and refuses a listed chunk the file does not hold.
pub(crate) fn corpus_count(
    vectors_only: bool,
    chunks_path: &str,
    embeddings_path: &str,
    skip: Option<&court::SkipList>,
) -> Result<Corpus, Box<dyn std::error::Error>> {
    let declared_count: usize = arg("chunk-count", "0").parse()?;
    if vectors_only || declared_count > 0 {
        let (dim_probe, _) = court::EmbeddingReader::open(std::path::Path::new(embeddings_path))?;
        let rec = 12 + dim_probe as u64 * 4;
        let from_file = ((std::fs::metadata(embeddings_path)?.len() - 12) / rec) as usize;
        if declared_count > 0 && declared_count != from_file {
            return Err(format!(
                "--chunk-count={declared_count} disagrees with the embeddings file's \
                 {from_file} records"
            )
            .into());
        }
        return Ok(Corpus {
            rows: from_file,
            lines: None,
            left_out: skip.map_or(0, |list| list.len() as u64),
        });
    }
    let mut tally = skip.map(court::SkipList::tally);
    let (mut rows, mut lines) = (0usize, 0u64);
    for chunk in court::read_chunks(std::path::Path::new(chunks_path))? {
        let chunk = chunk?;
        lines += 1;
        if !tally.as_mut().is_some_and(|t| t.leave_out(chunk.chunk_id)) {
            rows += 1;
        }
    }
    let left_out = match tally {
        Some(tally) => tally.finish()?,
        None => 0,
    };
    Ok(Corpus {
        rows,
        lines: Some(lines),
        left_out,
    })
}
