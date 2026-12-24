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
//! and the error points to the operator docs on deciding by hand or
//! rebuilding the shard.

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
    Err(describe(data_dir, &only_certain_moves(found)))
}

/// `found` with each move that is not certain turned into an entry
/// without a command: a directory whose name is not the shard id its
/// record holds (a copy such as `backup-s0`), a target already on disk,
/// a target that more than one entry would move to, and a target inside
/// an entry that has no command (a shard named like a root). Run as
/// printed, the second `mv` onto one target puts the first directory in
/// service and the second inside it, and a shard moved into another one
/// leaves with it.
fn only_certain_moves(found: Vec<Found>) -> Vec<Found> {
    let mut targets = std::collections::BTreeMap::<PathBuf, Vec<PathBuf>>::new();
    for item in &found {
        if let Found::Move { from, to } = item {
            targets.entry(to.clone()).or_default().push(from.clone());
        }
    }
    let left: Vec<PathBuf> = found
        .iter()
        .filter_map(|item| match item {
            Found::Unknown { path, .. } => Some(path.clone()),
            Found::Move { .. } => None,
        })
        .collect();
    found
        .into_iter()
        .map(|item| {
            let Found::Move { from, to } = item else {
                return item;
            };
            match uncertain(&from, &to, &targets[&to], &left) {
                Some(why) => Found::Unknown { path: from, why },
                None => Found::Move { from, to },
            }
        })
        .collect()
}

/// Why the move of `from` to `to` is not certain, if it is not.
fn uncertain(from: &Path, to: &Path, claimants: &[PathBuf], left: &[PathBuf]) -> Option<String> {
    let shard_id = to.file_name()?.to_string_lossy();
    if from.file_name()?.to_string_lossy() != shard_id {
        return Some(format!(
            "its placed.toml names shard {shard_id:?}, not the directory's own name; it may be \
             a copy of that shard"
        ));
    }
    if let Some(outer) = left.iter().find(|path| to.starts_with(path)) {
        return Some(format!(
            "its new place {} is inside {}, which has to move first",
            to.display(),
            outer.display()
        ));
    }
    if std::fs::symlink_metadata(to).is_ok() {
        return Some(format!(
            "its new place {} already exists; compare the two and keep one",
            to.display()
        ));
    }
    let others: Vec<String> = claimants
        .iter()
        .filter(|other| other.as_path() != from)
        .map(|other| other.display().to_string())
        .collect();
    if others.is_empty() {
        return None;
    }
    Some(format!(
        "{} also records shard {shard_id:?} of this collection; keep one",
        others.join(", ")
    ))
}

/// What the old layout left at `<data_dir>/<name>`, if anything.
fn inspect(data_dir: &Path, name: &str) -> Result<Vec<Found>, String> {
    let path = data_dir.join(name);
    let meta =
        std::fs::symlink_metadata(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
    if meta.file_type().is_symlink() {
        return linked(name, path);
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

/// A link at `<data_dir>/<name>`: listed, without a command, when it
/// leads to a directory of the old layout (a placed shard, split staging
/// or the markers), since moving a relative link leaves it dangling. A
/// link to anything else, a collection root on another disk included,
/// is not of the old layout.
fn linked(name: &str, path: PathBuf) -> Result<Vec<Found>, String> {
    if !std::fs::metadata(&path).is_ok_and(|meta| meta.is_dir()) {
        return Ok(Vec::new());
    }
    let old = match PlacedShard::load(&path) {
        Ok(Some(_)) => true,
        Ok(None) => {
            name != UNNAMED_ROOT
                && name != NAMED_ROOTS
                && (name.ends_with(".split") || name == RETIRED_DIR)
        }
        Err(error) => return Err(error),
    };
    if !old {
        return Ok(Vec::new());
    }
    Ok(vec![Found::Unknown {
        why: "a link to a directory of the old layout; move the directory it leads to, then \
              remove the link"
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
