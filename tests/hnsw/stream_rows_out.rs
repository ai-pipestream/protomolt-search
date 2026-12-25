//! Writes, for a [`super::profile_data`] placement, the corpus rows each
//! shard holds in ingest order: `PROFILE_OUT/shard-NN.rows`, little-endian
//! u32 corpus row numbers (rows of `PROFILE_VECTORS` counted from 0, after
//! `PROFILE_OFFSET`), plus `counts.tsv`. `PROFILE_KEEP_SHARDS` keeps the
//! first that many shards.

use std::io::Write;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
#[ignore = "a tool, run by hand"]
fn stream_profile_row_lists() {
    let dim = env_usize("PROFILE_DIM", 256);
    let shards = env_usize("PROFILE_SHARDS", 8);
    let rows = env_usize("PROFILE_ROWS", 1_000_000);
    let keep = env_usize("PROFILE_KEEP_SHARDS", shards);
    let first = env_usize("PROFILE_OFFSET", 0);
    let path = std::env::var("PROFILE_VECTORS").expect("PROFILE_VECTORS");
    let placement = std::env::var("PROFILE_PLACEMENT").unwrap_or_else(|_| "even".into());
    let out = std::path::PathBuf::from(std::env::var("PROFILE_OUT").expect("PROFILE_OUT"));
    std::fs::create_dir_all(&out).unwrap();
    let corpus = super::profile_data::read_rows(&path, first, shards * rows, dim);
    let groups = super::profile_data::placement_rows(&corpus, dim, shards, &placement);
    let mut counts = std::fs::File::create(out.join("counts.tsv")).unwrap();
    writeln!(counts, "shard\trows\timage_bytes_m32").unwrap();
    for (s, group) in groups.iter().take(keep).enumerate() {
        let mut f = std::io::BufWriter::new(
            std::fs::File::create(out.join(format!("shard-{s:02}.rows"))).unwrap(),
        );
        for &i in group {
            f.write_all(&((first + i) as u32).to_le_bytes()).unwrap();
        }
        writeln!(counts, "{s}\t{}\t{}", group.len(), group.len() * 1297).unwrap();
    }
    println!(
        "{placement}: wrote {keep} of {shards} shards to {}",
        out.display()
    );
}
