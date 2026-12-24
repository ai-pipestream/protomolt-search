//! The check for the data directory layout from before collection
//! roots: every collection's shards sat directly under the data
//! directory (`<data-dir>/<shard_id>/placed.toml`,
//! `<data-dir>/<shard_id>.split`, `<data-dir>/retired`), so collections
//! that both had a shard of one id shared its files. A node that finds
//! that layout does not start: the serving binary checks before it
//! serves a configured shard or registers, and [`super::NodeAgent::start`]
//! before the agent registers. The error lists each move; nothing is
//! moved.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use super::state::{NAMED_ROOTS, RETIRED_DIR, SHARDS_DIR, SPLITS_DIR, UNNAMED_ROOT};
use super::{PlacedShard, SplitState};

/// Where one old directory goes: a path, or, when the old files do not
/// say which collection they are of, how the operator finds it.
enum Target {
    Path(PathBuf),
    Unknown(String),
}

/// Fail when `data_dir` holds anything of the old shared layout, naming
/// each move and the directories to create for them first.
pub fn check_data_dir_layout(data_dir: &Path) -> Result<(), String> {
    let entries = match std::fs::read_dir(data_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("read data dir {}: {error}", data_dir.display())),
    };
    let mut moves = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("read data dir {}: {e}", data_dir.display()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        // Followed through a link: a linked shard directory is a shard.
        if !entry.path().is_dir() {
            continue;
        }
        moves.extend(old_layout_moves(data_dir, &name)?);
    }
    if moves.is_empty() {
        return Ok(());
    }
    moves.sort_by(|a, b| a.0.cmp(&b.0));
    Err(describe(data_dir, &moves))
}

/// The error text for `moves`.
fn describe(data_dir: &Path, moves: &[(PathBuf, Target)]) -> String {
    let parents: BTreeSet<&Path> = moves
        .iter()
        .filter_map(|(_, to)| match to {
            Target::Path(path) => path.parent(),
            Target::Unknown(_) => None,
        })
        .collect();
    let listed: Vec<String> = moves
        .iter()
        .map(|(from, to)| match to {
            Target::Path(path) => format!("{} -> {}", from.display(), path.display()),
            Target::Unknown(text) => format!("{} -> {text}", from.display()),
        })
        .collect();
    let mkdir: Vec<String> = parents.iter().map(|p| p.display().to_string()).collect();
    format!(
        "data dir {} holds placed shards in the old shared layout; each collection now keeps \
         its files under {}/<name> ({} for the unnamed collection). Stop the node, create the \
         parent directories (mkdir -p {}), and move: {}",
        data_dir.display(),
        data_dir.join(NAMED_ROOTS).display(),
        data_dir.join(UNNAMED_ROOT).display(),
        mkdir.join(" "),
        listed.join("; ")
    )
}

/// The moves for one directory `name` of the data directory: a placed
/// shard, a split's staging (`<id>.split`), or the markers of configured
/// shards a split took out of service, each marker on its own. A new
/// root (`unnamed`, `collection`) is a move only when it is itself an old
/// shard of that id, which has a `placed.toml` of its own.
fn old_layout_moves(data_dir: &Path, name: &str) -> Result<Vec<(PathBuf, Target)>, String> {
    let path = data_dir.join(name);
    if let Some(placed) = PlacedShard::load(&path)? {
        let to = super::collection_root(data_dir, &placed.collection)?
            .join(SHARDS_DIR)
            .join(&placed.shard_id);
        return Ok(vec![(path, Target::Path(to))]);
    }
    if name == UNNAMED_ROOT || name == NAMED_ROOTS {
        return Ok(Vec::new());
    }
    if let Some(shard_id) = name.strip_suffix(".split") {
        return Ok(vec![(path, target(data_dir, shard_id, SPLITS_DIR)?)]);
    }
    if name != RETIRED_DIR {
        return Ok(Vec::new());
    }
    let mut moves = Vec::new();
    for marker in std::fs::read_dir(&path).map_err(|e| format!("read {}: {e}", path.display()))? {
        let marker = marker.map_err(|e| format!("read {}: {e}", path.display()))?;
        let shard_id = marker.file_name().to_string_lossy().into_owned();
        moves.push((marker.path(), target(data_dir, &shard_id, RETIRED_DIR)?));
    }
    Ok(moves)
}

/// Where the split staging or the marker of `shard_id` goes, under
/// `kind` of its collection's root. The old files do not name a
/// collection, so it is read from the split's shards: the source when
/// it was placed here, else a child the split placed here.
fn target(data_dir: &Path, shard_id: &str, kind: &str) -> Result<Target, String> {
    let mut candidates = vec![shard_id.to_string()];
    if let Some(split) = SplitState::load(&data_dir.join(format!("{shard_id}.split")))? {
        candidates.extend(split.children.into_iter().map(|child| child.shard_id));
    }
    for candidate in candidates {
        if super::state::check_path_component("shard id", &candidate).is_err() {
            continue;
        }
        if let Some(placed) = PlacedShard::load(&data_dir.join(&candidate))? {
            let root = super::collection_root(data_dir, &placed.collection)?;
            return Ok(Target::Path(root.join(kind).join(shard_id)));
        }
    }
    Ok(Target::Unknown(format!(
        "<root of the collection of shard {shard_id:?}>/{kind}/{shard_id} (no placed shard \
         here names it: it is the collection this node's configuration gives shard \
         {shard_id:?}, or the control plane's map shows)"
    )))
}
