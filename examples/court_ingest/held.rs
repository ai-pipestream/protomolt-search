//! `--resume` counts rows, and which chunk a row holds depends on the skip
//! list. A shard begun without the list, or with another one, holds other
//! chunks at the same rows: going on from its count would lose a chunk for
//! each one it holds too many, and every total would still add up.

use std::io::BufRead;

use super::*;

/// Ids asked for in one call.
const BATCH: usize = 256;

/// Refuse a shard whose first `docs` rows are not the chunks this run would
/// have put there.
///
/// Comparing a few rows is enough. Both lists leave the chunks in file order,
/// so with the first and the last row right, the two lists can only differ
/// around a chunk this run leaves out and the shard does not, and then the
/// row before or after that chunk is another one.
pub(super) async fn check_held(
    plan: &Plan,
    client: &mut NodeServiceClient<pipestream_search::http2::Channel>,
    shard: usize,
    docs: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let first = client
        .health(HealthRequest {})
        .await?
        .into_inner()
        .slot_offset;
    let start = plan.bounds[shard].0;
    let (path, skip) = (plan.chunks_path.clone(), plan.skip.clone());
    let marks = tokio::task::spawn_blocking(move || {
        rows_to_compare(&path, skip.as_ref(), start..start + docs)
    })
    .await??;
    let spec = analysis_spec();
    for marks in marks.chunks(BATCH) {
        let id = |position: usize| first + (position - start) as u64;
        let held = client
            .get_documents(GetDocumentsRequest {
                doc_ids: marks.iter().map(|(position, _)| id(*position)).collect(),
                ..Default::default()
            })
            .await?
            .into_inner()
            .documents;
        let held: HashMap<u64, _> = held.into_iter().map(|d| (d.doc_id, d)).collect();
        for (position, line) in marks {
            let chunk: Chunk = serde_json::from_str(line)?;
            let chunk_id = chunk.chunk_id;
            let want = document(chunk, &spec, &plan.columns);
            let same = held
                .get(&id(*position))
                .is_some_and(|d| d.text == want.text && d.lineage == want.lineage);
            if !same {
                return Err(format!(
                    "shard {shard}: row {} does not hold chunk {chunk_id}, so the shard was \
                     begun with another skip list or another source; empty it and ingest it \
                     again",
                    position - start
                )
                .into());
            }
        }
    }
    Ok(())
}

/// The first and the last of the file rows `rows`, and the ones next to each
/// chunk left out between them, with their lines.
fn rows_to_compare(
    chunks_path: &str,
    skip: Option<&court::SkipList>,
    rows: std::ops::Range<usize>,
) -> Result<Vec<(usize, String)>, String> {
    let file = std::fs::File::open(chunks_path).map_err(|e| e.to_string())?;
    let (mut found, mut previous) = (Vec::new(), None);
    let (mut position, mut after_gap) = (0, true);
    for line in std::io::BufReader::new(file).lines() {
        let line = line.map_err(|e| e.to_string())?;
        if let Some(list) = skip {
            if list.contains(court::chunk_id_of(&line)?) {
                found.extend(previous.take());
                after_gap = true;
                continue;
            }
        }
        if position == rows.end {
            break;
        }
        if position >= rows.start {
            if std::mem::take(&mut after_gap) {
                found.push((position, line));
            } else {
                previous = Some((position, line));
            }
        }
        position += 1;
    }
    found.extend(previous);
    if position < rows.end {
        return Err(format!("the chunks file ends before row {}", rows.end));
    }
    Ok(found)
}
