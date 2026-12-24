//! The check for the data directory layout from before collection
//! roots: every collection's shards sat directly under the data
//! directory (`<data-dir>/<shard_id>/placed.toml`,
//! `<data-dir>/<shard_id>.split`, `<data-dir>/retired`), so collections
//! that both had a shard of one id shared its files. A node that finds
//! that layout does not start: the serving binary checks before it
//! serves a configured shard or registers, and [`super::NodeAgent::start`]
//! before the agent registers. Nothing is moved.
//!
//! The error gives shell commands only for a move that is certain: a
//! real directory whose `placed.toml` names its collection, going to a
//! path outside itself. Everything else (split staging, the markers of
//! split-out configured shards, links, a shard named like a new root)
//! is listed with the reason its place cannot be told from its files,
//! and docs/cluster-control.md ("Moving from the shared layout") says
//! how to decide by hand or rebuild the shard.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use super::state::{NAMED_ROOTS, RETIRED_DIR, SHARDS_DIR, UNNAMED_ROOT};
use super::PlacedShard;

/// What the check found at one path of the old layout.
enum Found {
    /// A placed shard whose record names its collection.
    Move { from: PathBuf, to: PathBuf },
    /// An entry whose place the files do not tell.
    Unknown { path: PathBuf, why: String },
}

/// The docs section an operator reads for the entries with no command.
const DOCS: &str = "docs/cluster-control.md, \"Moving from the shared layout\"";

/// Fail when `data_dir` holds anything of the old shared layout,
/// listing all of it: shell commands for the certain moves, and the
/// paths whose place cannot be told.
pub fn check_data_dir_layout(data_dir: &Path) -> Result<(), String> {
    let entries = match std::fs::read_dir(data_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("read data dir {}: {error}", data_dir.display())),
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("read data dir {}: {e}", data_dir.display()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        found.extend(inspect(data_dir, &name)?);
    }
    if found.is_empty() {
        return Ok(());
    }
    Err(describe(data_dir, &found))
}

/// What the old layout left at `<data_dir>/<name>`, if anything.
fn inspect(data_dir: &Path, name: &str) -> Result<Vec<Found>, String> {
    let path = data_dir.join(name);
    let meta =
        std::fs::symlink_metadata(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
    if meta.file_type().is_symlink() {
        // A link in the data directory is not of the new layout either.
        return Ok(vec![Found::Unknown {
            why: "a link; the program does not follow it to decide where it goes".to_string(),
            path,
        }]);
    }
    if !meta.is_dir() {
        return Ok(Vec::new());
    }
    if let Some(placed) = PlacedShard::load(&path)? {
        let to = super::collection_root(data_dir, &placed.collection)?
            .join(SHARDS_DIR)
            .join(&placed.shard_id);
        if to.starts_with(&path) {
            return Ok(vec![Found::Unknown {
                why: format!(
                    "placed shard {:?} of collection {:?}, whose new place {} is inside it",
                    placed.shard_id,
                    placed.collection,
                    to.display()
                ),
                path,
            }]);
        }
        return Ok(vec![Found::Move { from: path, to }]);
    }
    if name == UNNAMED_ROOT || name == NAMED_ROOTS {
        return Ok(Vec::new());
    }
    if let Some(shard_id) = name.strip_suffix(".split") {
        return Ok(vec![Found::Unknown {
            why: format!("staging of a split of shard {shard_id:?}; it does not name a collection"),
            path,
        }]);
    }
    if name != RETIRED_DIR {
        return Ok(Vec::new());
    }
    Ok(vec![Found::Unknown {
        why: "markers of configured shards a split took out of service; they do not name a \
              collection"
            .to_string(),
        path,
    }])
}

/// The error text for `found`.
fn describe(data_dir: &Path, found: &[Found]) -> String {
    let mut moves: Vec<(&PathBuf, &PathBuf)> = Vec::new();
    let mut unknown: Vec<(&PathBuf, &str)> = Vec::new();
    for item in found {
        match item {
            Found::Move { from, to } => moves.push((from, to)),
            Found::Unknown { path, why } => unknown.push((path, why)),
        }
    }
    moves.sort();
    unknown.sort();
    let mut text = format!(
        "data dir {} holds files in the old shared layout; each collection now keeps its files \
         under {}/<name> ({} for the unnamed collection). The node does not start until \
         every entry below is moved or removed.",
        data_dir.display(),
        data_dir.join(NAMED_ROOTS).display(),
        data_dir.join(UNNAMED_ROOT).display(),
    );
    if !moves.is_empty() {
        let parents: BTreeSet<&Path> = moves.iter().filter_map(|(_, to)| to.parent()).collect();
        text.push_str("\nWith the node stopped, run:\n");
        let quoted: Vec<String> = parents.iter().map(|p| shell_quote(p)).collect();
        text.push_str(&format!("mkdir -p {}\n", quoted.join(" ")));
        for (from, to) in &moves {
            text.push_str(&format!("mv {} {}\n", shell_quote(from), shell_quote(to)));
        }
    }
    if !unknown.is_empty() {
        text.push_str(&format!(
            "\nThe place of these cannot be told from their files; decide by hand or rebuild \
             the shard ({DOCS}):\n"
        ));
        for (path, why) in &unknown {
            text.push_str(&format!("{}: {why}\n", path.display()));
        }
    }
    text
}

/// `path` as one single-quoted shell word.
fn shell_quote(path: &Path) -> String {
    format!("'{}'", path.display().to_string().replace('\'', r"'\''"))
}
