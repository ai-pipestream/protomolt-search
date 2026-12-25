//! Writes held-out queries and their exact answers for a placement, for a
//! fleet test run elsewhere. `PROFILE_OUT/queries.f32` holds
//! `PROFILE_QUERIES` rows of `PROFILE_VECTORS` from `PROFILE_QUERY_OFFSET`,
//! one every `PROFILE_QUERY_STRIDE` rows (little-endian f32, `dim` each).
//! For each count `S` in `PROFILE_ANSWER_SHARDS` (default `8`),
//! `answers-S.tsv` lists the exact top `PROFILE_ANSWER_K` (default 10,000)
//! of each query over shards `0..S` of the placement: query, rank, shard,
//! row within the shard (ingest order), corpus row, exact score.

use std::io::Write;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
#[ignore = "a tool, run by hand"]
fn stream_profile_exact_answers() {
    let dim = env_usize("PROFILE_DIM", 256);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let rows = env_usize("PROFILE_ROWS", 1_000_000);
    let first = env_usize("PROFILE_OFFSET", 0);
    let queries_n = env_usize("PROFILE_QUERIES", 200);
    let q_first = env_usize("PROFILE_QUERY_OFFSET", first + shards * rows);
    let stride = env_usize("PROFILE_QUERY_STRIDE", 1).max(1);
    let k = env_usize("PROFILE_ANSWER_K", 10_000);
    let counts: Vec<usize> = std::env::var("PROFILE_ANSWER_SHARDS")
        .ok()
        .map(|v| v.split(',').filter_map(|c| c.trim().parse().ok()).collect())
        .unwrap_or_else(|| vec![shards]);
    let path = std::env::var("PROFILE_VECTORS").expect("PROFILE_VECTORS");
    let placement = std::env::var("PROFILE_PLACEMENT").unwrap_or_else(|_| "even".into());
    let out = std::path::PathBuf::from(std::env::var("PROFILE_OUT").expect("PROFILE_OUT"));
    std::fs::create_dir_all(&out).unwrap();

    let queries: Vec<f32> = (0..queries_n)
        .flat_map(|i| super::profile_data::read_rows(&path, q_first + i * stride, 1, dim))
        .collect();
    let mut qf = std::io::BufWriter::new(std::fs::File::create(out.join("queries.f32")).unwrap());
    for v in &queries {
        qf.write_all(&v.to_le_bytes()).unwrap();
    }
    drop(qf);
    std::fs::write(
        out.join("queries.txt"),
        format!(
            "{queries_n} queries, rows {q_first} + i*{stride} of {path}, {dim} dims, little-endian f32\n"
        ),
    )
    .unwrap();

    let corpus = super::profile_data::read_rows(&path, first, shards * rows, dim);
    let groups = super::profile_data::placement_rows(&corpus, dim, shards, &placement);
    for &count in &counts {
        // (shard, row within shard, corpus index) of every row in shards 0..count.
        let members: Vec<(u32, u32, u32)> = groups
            .iter()
            .take(count)
            .enumerate()
            .flat_map(|(s, g)| {
                g.iter()
                    .enumerate()
                    .map(move |(r, &i)| (s as u32, r as u32, i as u32))
            })
            .collect();
        let tops = exact_tops(&queries, &corpus, &members, dim, k);
        let mut f = std::io::BufWriter::new(
            std::fs::File::create(out.join(format!("answers-{count}.tsv"))).unwrap(),
        );
        writeln!(f, "query\trank\tshard\trow_in_shard\tcorpus_row\tscore").unwrap();
        for (qi, top) in tops.iter().enumerate() {
            for (rank, &(m, score)) in top.iter().enumerate() {
                let (s, r, i) = members[m];
                writeln!(
                    f,
                    "{qi}\t{}\t{s}\t{r}\t{}\t{score}",
                    rank + 1,
                    first + i as usize
                )
                .unwrap();
            }
        }
        println!(
            "{placement}: answers over shards 0..{count} written to {}",
            out.display()
        );
    }
}

/// Per query, the exact best `k` of `members` as (member, score), best first.
fn exact_tops(
    queries: &[f32],
    corpus: &[f32],
    members: &[(u32, u32, u32)],
    dim: usize,
    k: usize,
) -> Vec<Vec<(usize, f32)>> {
    use rayon::prelude::*;
    queries
        .chunks_exact(dim)
        .map(|q| {
            let mut scored: Vec<(usize, f32)> = members
                .par_iter()
                .enumerate()
                .map(|(m, &(_, _, i))| {
                    let i = i as usize;
                    (
                        m,
                        pipestream_search::exact_vectors::dot(&corpus[i * dim..(i + 1) * dim], q),
                    )
                })
                .collect();
            let kk = k.min(scored.len());
            scored.select_nth_unstable_by(kk - 1, |a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            scored.truncate(kk);
            scored.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            scored
        })
        .collect()
}
