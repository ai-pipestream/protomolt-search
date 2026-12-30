use std::path::PathBuf;

mod columns;
mod files;
mod memory;
mod option;
mod raft;
mod roles;
mod shard_first_ids;

/// The arguments of one test plus `--allow-plaintext`, a vector field name
/// and a vector embedding: these tests bind the non-loopback defaults and
/// are about other options, plaintext off loopback needs the explicit flag,
/// and every shard needs a vector field name and the embedding it holds.
fn args(pairs: &[&str]) -> Vec<String> {
    let mut v = args_raw(pairs);
    if !pairs.iter().any(|p| p.starts_with("--vector-field")) {
        v.push("--vector-field=vector".to_string());
    }
    if !pairs.iter().any(|p| p.starts_with("--vector-embedding")) {
        v.extend(EMBEDDING.map(String::from));
    }
    if !pairs
        .iter()
        .any(|p| p.starts_with("--tls-") || *p == "--allow-plaintext")
    {
        v.push("--allow-plaintext".to_string());
    }
    v
}

/// The embedding [`args`] states when a test gives none.
const EMBEDDING: [&str; 4] = [
    "--vector-embedding-model=test-model",
    "--vector-embedding-dims=128",
    "--vector-embedding-similarity=dot_product",
    "--vector-embedding-normalize=false",
];

fn args_raw(pairs: &[&str]) -> Vec<String> {
    pairs.iter().map(|s| s.to_string()).collect()
}

/// `pairs` with `extra` appended.
fn with(pairs: &[&str], extra: &[&str]) -> Vec<String> {
    let mut all = pairs.to_vec();
    all.extend_from_slice(extra);
    args(&all)
}

/// A file under the crate's `target/tmp`, unique to this process and `stem`.
fn temp_file(stem: &str, contents: &str) -> PathBuf {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{stem}_{}.toml", std::process::id()));
    std::fs::write(&path, contents).unwrap();
    path
}

/// `--config=<path>` for a file written by [`temp_file`].
fn config_flag(path: &std::path::Path) -> String {
    format!("--config={}", path.display())
}
