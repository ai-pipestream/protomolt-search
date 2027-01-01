//! The durable records the agent keeps under `--data-dir`: a placed
//! shard's `placed.toml`, a split's `split.toml`, and the marker a split
//! leaves for a configured source it retired.

use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::files::create_dir_durably;
use crate::pb::{HealthResponse, LogPosition};
use crate::wal::{EarlierLog, MadeFrom};

/// The durable record of a dynamically placed shard
/// (`<root>/shards/<shard_id>/placed.toml`, under its [`collection_root`]):
/// what the plan said when it was placed, the listener port it bound, and
/// how far its bootstrap got, so a restart resumes rather than repeats.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PlacedShard {
    pub shard_id: String,
    pub collection: String,
    pub slot_offset: u64,
    /// The exclusive upper end of the copy's global ids: the source's for
    /// a copy, the planned one for a split child.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_limit: Option<u64>,
    pub hash_lo: u64,
    pub hash_hi: u64,
    pub port: u16,
    /// The shard generation the plan assigned this copy (the action's
    /// `target_generation`): what the copy reports. The WAL cursor below
    /// is a different clock, the source's log generation.
    pub source_generation: u64,
    /// The record says which image is installed. Otherwise the copy takes one
    /// again: it has none, or the node stopped while another one went over it.
    /// It has one of the two then, as a whole.
    pub installed: bool,
    /// The node that the image is from. The log of another one can differ from
    /// where the image was made, so a copy of that one starts with its image.
    #[serde(default)]
    pub image_of: String,
    /// The copy is or was the primary, so it can have rows that the node of its
    /// image lacks, and lack some that this one took since. Until it has another
    /// image it can't go on from the cursor.
    #[serde(default)]
    pub leads: bool,
    /// The copy takes rows from clients: it is the primary as far as this node
    /// knows. Written before it is let take them, and taken back before it
    /// follows another, so a node that starts again lets clients in only when
    /// they were let in when it stopped. A former primary has rows of its own
    /// (`leads`) and takes none.
    #[serde(default)]
    pub open: bool,
    /// The copy leads and has not looked yet for rows at its end that a cut-off round
    /// left without vectors. Until it has, no client gets in.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub may_be_cut_off: bool,
    /// What the copy held when it began to take rows from clients, after it had
    /// followed the node of its image: see `OpenedWith`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opened_with: Option<OpenedWith>,
    /// The move action the copy was closed for, and 0 since it was let take
    /// rows again. Beside the record of the move, which a restore or a lost file
    /// can take away: a copy open for clients that neither names may not be
    /// removed (`NodeAgent::may_go`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub closed_for_move: u64,
    /// A plan named the copy's shard as replaced by a split or a merge
    /// (`ClusterPlan.replaced_shards`): the copy takes no rows from clients, and
    /// may be removed when a plan lists that. The plane never takes a replaced
    /// shard back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replaced: bool,
    /// Why no image may go over the copy: it can have records that the image of its
    /// source lacks (`node_agent::overwrite`). Until an image goes in, the copy has read
    /// on in its primary's log, or it is given up, it is reported not ready, so nothing
    /// counts on it as a copy.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub keeps_its_rows: String,
    /// The replication cursor after the last successful catch-up.
    pub cursor_generation: u64,
    pub cursor_clock: u64,
    /// The identity of the log the cursor is in (the source's
    /// `wal_log_id`). Empty in a record written before log identities:
    /// such a copy states no position and is refused catch-up until it
    /// is copied again.
    #[serde(default)]
    pub cursor_log: String,
    /// The log that a compaction made that one from, as the source says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_log_made_from: Option<MadeFrom>,
    /// The identities that log wrote under before its restarts, as the
    /// source sent them with the records (`ReadWalResponse.earlier`): the
    /// copy states them with its position, so the plane sees it in the same
    /// log as a copy that is still in one of them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cursor_log_earlier: Vec<EarlierLog>,
    /// What the copy held at the cursor, so that the rows of a round that was cut
    /// off can be told from those before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_at_cursor: Option<HeldAtCursor>,
    /// Caught up within the lag bound at least once: reported ready.
    pub ready: bool,
    /// The action for which the copy asks its source to take no more writes; 0 for
    /// none.
    #[serde(default)]
    pub asks_to_close_for: u64,
    /// The generation that a ready copy had before another image went over it,
    /// until it has caught up with that one's source. It is reported with this
    /// one meanwhile: it can take over, and a primary of a later generation
    /// shares no searches with it as long as it can lack rows of that one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation_before: Option<u64>,
    /// The action whose completion the plane acknowledged, when one did.
    pub completed_action: u64,
    /// The split that placed the shard here as a child, until the plane has
    /// taken its children; 0 otherwise. Another node can finish the split of
    /// the same source, and its children have these names and other ids.
    #[serde(default)]
    pub split_action: u64,
}

/// The log a copy followed and what it held from it as it opened.
///
/// The copy held a prefix of that log then. Within one log identity and
/// generation the source only appends: every record that holds data adds a
/// vector slot or a document slot, or deletes a live row, so each count grows
/// with it, and a binding is logged only before the first row. So when the
/// copy held a row, and the source still writes the same log with the same
/// three counts, the source has nothing that the copy lacks. A compaction, a
/// restart that cut records, a restore and a promotion each start another log
/// identity or generation, and the counts then say nothing.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OpenedWith {
    pub log: String,
    pub generation: u64,
    pub vector_slots: u64,
    pub document_slots: u64,
    pub deleted: u64,
}

/// The whole rows of a copy, and the parts that its records brought: each document, each
/// vector and each delete is one. A compaction of the copy, which drops rows, starts
/// another generation of its own log, and the numbers of two generations say nothing
/// about each other.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct HeldAtCursor {
    pub generation: u64,
    pub whole_rows: u64,
    /// Nothing in a note from before parts were counted, which shows none past it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<u64>,
}

/// What a copy has past the place that it states, from a round of its catch-up that was
/// cut off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct PastCursor {
    pub(super) whole_rows: u64,
    pub(super) parts: u64,
}

impl HeldAtCursor {
    pub(super) fn of(health: &HealthResponse) -> Self {
        Self {
            generation: health.wal_generation,
            whole_rows: match health.num_vectors {
                0 => health.document_slots,
                vectors => vectors.min(health.document_slots),
            },
            parts: Some(health.num_vectors + health.document_slots + health.deleted_docs),
        }
    }
}

impl PlacedShard {
    /// What the copy, which is as `health` says, has past the cursor.
    pub(super) fn past_cursor(&self, health: &HealthResponse) -> PastCursor {
        let now = HeldAtCursor::of(health);
        let then = self.held_at_cursor.filter(|_| !self.leads);
        let then = then.filter(|then| then.generation == now.generation);
        then.map_or(PastCursor::default(), |then| PastCursor {
            whole_rows: now.whole_rows.saturating_sub(then.whole_rows),
            parts: match (now.parts, then.parts) {
                (Some(now), Some(then)) => now.saturating_sub(then),
                _ => 0,
            },
        })
    }

    /// The logs that the copy has every record of, each up to its end, by where it
    /// has read them: the one its cursor is in, and that one's identities before
    /// restarts. None while no image of it is installed.
    pub(super) fn has_read(&self) -> Vec<EarlierLog> {
        if !self.installed || self.cursor_log.is_empty() {
            return Vec::new();
        }
        let mut logs = self.cursor_log_earlier.clone();
        logs.push(EarlierLog {
            log_id: self.cursor_log.clone(),
            end_clock: self.cursor_clock,
        });
        logs
    }

    /// The place in its source's log up to which the copy has read, with the
    /// identities that log wrote under before its restarts. A copy that follows
    /// names no other log: it goes on in its primary's.
    pub(super) fn cursor(&self) -> LogPosition {
        LogPosition {
            wal_generation: self.cursor_generation,
            clock: self.cursor_clock,
            log_id: self.cursor_log.clone(),
            made_from: self.cursor_log_made_from.clone().map(Into::into),
            earlier: (self.cursor_log_earlier.iter())
                .map(|it| crate::pb::LogEnd {
                    log_id: it.log_id.clone(),
                    end_clock: it.end_clock,
                })
                .collect(),
            took_in: Vec::new(),
        }
    }

    /// The generation to report. That of a primary is the one that it has.
    pub(super) fn reported_generation(&self, is_primary: bool) -> u64 {
        let before = self.generation_before.filter(|_| !is_primary);
        before.unwrap_or(self.source_generation)
    }

    /// Whether the copy keeps rows of its own, which an operator can have lead. One whose
    /// node was killed while an image went over it has no whole shard on record: unless it
    /// was ready before, it is none.
    pub(super) fn is_kept(&self) -> bool {
        !self.keeps_its_rows.is_empty() && (self.installed || self.ready)
    }

    /// Whether the copy can take the log of `node_id` from the cursor on. Each
    /// node numbers its own log.
    pub(super) fn goes_on_from(&self, node_id: &str) -> bool {
        self.installed && !self.leads && self.image_of == node_id
    }

    /// The copy has what its primary has, up to the lag bound.
    pub(super) fn becomes_ready(&mut self) {
        self.ready = true;
        self.generation_before = None;
    }

    pub fn path(dir: &Path) -> PathBuf {
        dir.join("placed.toml")
    }

    pub fn load(dir: &Path) -> Result<Option<Self>, String> {
        load_toml(&Self::path(dir))
    }

    /// Write the record durably: the file is synced before it replaces
    /// the old one, and the directory after.
    pub fn write(&self, dir: &Path) -> Result<(), String> {
        let text = toml::to_string(self).map_err(|e| format!("encode placed shard: {e}"))?;
        publish_toml(dir, &Self::path(dir), &text)
    }
}

/// Give a placed shard that states no slot limit one: the explicit,
/// offline step for shards placed before limits existed. Run it with the
/// node agent stopped; the agent rewrites `placed.toml` while it runs.
/// Refused, by name, when the shard has no record under the collection's
/// root of `data_dir` ([`collection_root`]), when
/// the limit is not above its offset, or when it already states a
/// different limit (a split is what changes a limit). The next open
/// refuses a limit below the ids the shard holds.
pub fn set_placed_slot_limit(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
    slot_limit: u64,
) -> Result<PlacedShard, String> {
    super::check_data_dir_layout(data_dir)?;
    check_path_component("shard id", shard_id)?;
    let dir = collection_root(data_dir, collection)?
        .join(SHARDS_DIR)
        .join(shard_id);
    let mut placed = PlacedShard::load(&dir)?.ok_or_else(|| {
        format!(
            "no placed shard {shard_id:?}: {} does not exist",
            PlacedShard::path(&dir).display()
        )
    })?;
    if placed.shard_id != shard_id {
        return Err(format!(
            "{} names shard {:?}, not {shard_id:?}",
            PlacedShard::path(&dir).display(),
            placed.shard_id
        ));
    }
    match placed.slot_limit {
        Some(held) if held == slot_limit => return Ok(placed),
        Some(held) => {
            return Err(format!(
                "placed shard {shard_id:?} already states slot limit {held}; a split, not this \
                 step, changes a limit"
            ))
        }
        None => {}
    }
    crate::slot_range::check_reported(
        &format!("placed shard {shard_id:?}"),
        placed.slot_offset,
        Some(slot_limit),
        0,
    )?;
    placed.slot_limit = Some(slot_limit);
    placed.write(&dir)?;
    Ok(placed)
}

/// One child of a split, as chosen when the split started.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitChild {
    pub shard_id: String,
    pub hash_lo: u64,
    pub hash_hi: u64,
    pub slot_offset: u64,
    /// The exclusive upper end of the child's global ids, fixed with its
    /// offset when the split starts.
    pub slot_limit: u64,
}

/// Durable progress of one `SPLIT_SHARD` action
/// (`<root>/splits/<shard_id>/split.toml`): the children and their
/// ranges are fixed when the split starts, so a retry after a crash
/// resumes the same split rather than starting another.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitState {
    pub action_id: u64,
    pub shard_id: String,
    pub source_generation: u64,
    pub target_generation: u64,
    pub children: Vec<SplitChild>,
    /// The baseline images are built and the children placed.
    pub built: bool,
    /// The live tail cursor into the children.
    pub live: Option<crate::replication::LiveReshardState>,
    /// The source's ingest is fenced; a start puts the fence up again before
    /// it serves the source.
    pub fenced: bool,
    /// The plane has taken the children, and the source is retired.
    pub completed: bool,
}

impl SplitState {
    pub fn path(dir: &Path) -> PathBuf {
        dir.join("split.toml")
    }

    /// The record in `dir`, if there is one. That it is out of reach does not
    /// say that there is none.
    pub fn load(dir: &Path) -> Result<Option<Self>, String> {
        let path = Self::path(dir);
        path.try_exists()
            .map_err(|e| format!("look for {}: {e}", path.display()))?;
        load_toml(&path)
    }

    pub fn write(&self, dir: &Path) -> Result<(), String> {
        let text = toml::to_string(self).map_err(|e| format!("encode split state: {e}"))?;
        publish_toml(dir, &Self::path(dir), &text)
    }

    /// The children's ids, joined for a message.
    pub(super) fn child_names(&self) -> String {
        self.children
            .iter()
            .map(|child| child.shard_id.as_str())
            .collect::<Vec<_>>()
            .join(" and ")
    }

    /// What the marker of a configured source says about this split.
    pub(super) fn retirement(&self) -> String {
        let (action, children) = (self.action_id, self.child_names());
        format!("split by action {action} into {children}\n")
    }

    /// Whether this split has not ended, and is one of the shard that is
    /// served here now: a `placed` one can have got the name later, from a
    /// merge, and is of another generation then.
    pub(super) fn is_open_for(&self, placed: Option<&PlacedShard>) -> bool {
        !self.completed
            && placed.is_none_or(|placed| placed.source_generation == self.source_generation)
    }

    /// What the source's fence says to a client that writes.
    pub(super) fn fence(&self) -> String {
        format!(
            "shard {:?} is splitting into {} (action {}); retry against the new topology",
            self.shard_id,
            self.child_names(),
            self.action_id
        )
    }
}

/// The directory of the split of `shard_id`.
pub(super) fn split_dir(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
) -> Result<PathBuf, String> {
    check_path_component("shard id", shard_id)?;
    Ok(collection_root(data_dir, collection)?
        .join(SPLITS_DIR)
        .join(shard_id))
}

/// The record of the last split of `shard_id`. A configured shard can have an
/// id that cannot name a directory. It has none then, since a split makes its
/// directory through the same check.
pub(super) fn last_split(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
) -> Result<Option<SplitState>, String> {
    match split_dir(data_dir, collection, shard_id) {
        Ok(dir) => SplitState::load(&dir),
        Err(_) => Ok(None),
    }
}

/// A TOML record at `path`; `None` when there is none.
pub(super) fn load_toml<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, String> {
    if !path.exists() {
        return Ok(None);
    }
    let text =
        std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    toml::from_str(&text)
        .map(Some)
        .map_err(|e| format!("parse {}: {e}", path.display()))
}

/// Write `text` beside `path` in `dir`, sync it, rename it into place, and
/// sync the directory.
pub(super) fn publish_toml(dir: &Path, path: &Path, text: &str) -> Result<(), String> {
    use std::io::Write;
    create_dir_durably(dir)?;
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let mut file =
        std::fs::File::create(&tmp).map_err(|e| format!("create {}: {e}", tmp.display()))?;
    file.write_all(text.as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("publish {}: {e}", path.display()))?;
    crate::postings::fsync_parent(path).map_err(|e| format!("fsync {}: {e}", path.display()))
}

/// The marker a split leaves for a configured source it retired: a line of
/// text that names the split.
pub(super) fn retired_marker(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
) -> Result<PathBuf, String> {
    check_path_component("shard id", shard_id)?;
    Ok(collection_root(data_dir, collection)?
        .join(RETIRED_DIR)
        .join(shard_id))
}

pub(super) fn write_retired_marker(marker: &Path, text: &str) -> Result<(), String> {
    let dir = marker
        .parent()
        .ok_or_else(|| format!("marker {} has no directory", marker.display()))?;
    publish_toml(dir, marker, text)
}

/// Why a configured shard that a split replaced takes no writes, when it has
/// a marker. As in [`last_split`], some ids have none.
pub(super) fn retired_fence(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
) -> Result<Option<String>, String> {
    let Ok(marker) = retired_marker(data_dir, collection, shard_id) else {
        return Ok(None);
    };
    match std::fs::read_to_string(&marker) {
        Ok(text) => Ok(Some(format!(
            "shard {shard_id:?} was taken out of service by a split ({}, marker {}); retry \
             against the new topology",
            text.trim(),
            marker.display()
        ))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("read split marker {}: {error}", marker.display())),
    }
}

/// Where one collection's agent keeps its files under the node's data
/// directory: `unnamed` for the unnamed collection, `collection/<name>`
/// for a named one. A node runs one agent per collection, all under one
/// data directory, and shard ids are chosen by each collection's own
/// control plane, so two collections can both have a shard "s0".
pub fn collection_root(data_dir: &Path, collection: &str) -> Result<PathBuf, String> {
    if collection.is_empty() {
        return Ok(data_dir.join(UNNAMED_ROOT));
    }
    check_path_component("collection name", collection)?;
    Ok(data_dir.join(NAMED_ROOTS).join(collection))
}

/// Fail a new directory `name` under `parent` when another entry
/// differs from it only by letter case. On a disk that folds case (the
/// default on macOS and Windows) the two would be one directory, so the
/// new shard or collection root would open the other one's files. When
/// an entry of exactly `name` is already there, the directory is not
/// new and passes: a node on a disk that keeps case may hold `S0` and
/// `s0` from before this check, and each opens its own files.
pub(super) fn refuse_case_twin(parent: &Path, name: &str, what: &str) -> Result<(), String> {
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("read {}: {error}", parent.display())),
    };
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("read {}: {e}", parent.display()))?;
        names.push(entry.file_name().to_string_lossy().into_owned());
    }
    if names.iter().any(|other| other == name) {
        return Ok(());
    }
    let folded = name.to_lowercase();
    for other in names {
        if other.to_lowercase() == folded {
            return Err(format!(
                "{what} {name:?} differs from {other:?} at {} only by letter case; on a disk \
                 that ignores case the two would share one directory",
                parent.display()
            ));
        }
    }
    Ok(())
}

/// The directory of an agent's root that holds its placed shards.
pub(super) const SHARDS_DIR: &str = "shards";
/// The directory of an agent's root that holds split staging.
pub(super) const SPLITS_DIR: &str = "splits";
/// The directory of an agent's root that holds the markers of configured
/// shards a split took out of service.
pub(super) const RETIRED_DIR: &str = "retired";
/// The directory of an agent's root that a removed shard goes to, to be
/// deleted. Nobody who moves a shard away by hand calls it that.
pub(super) const REMOVED_DIR: &str = "removed-by-agent";
/// The directory of an agent's root that names each placed shard it removed,
/// until the plane knows.
pub(super) const REMOVALS_DIR: &str = "removals";
/// The marks of copies an operator gave up (give-up-copy), apart from the
/// removal marks, which a start can write again.
pub(super) const GIVEN_UP_DIR: &str = "given_up";
/// The directory of an agent's root that names each shard it closed because
/// another node takes it over.
pub(super) const MOVES_DIR: &str = "moves";
/// The unnamed collection's root under the data directory.
pub(super) const UNNAMED_ROOT: &str = "unnamed";
/// The directory of the data directory that holds named collections' roots.
pub(super) const NAMED_ROOTS: &str = "collection";

/// Fail `value` unless it is one plain path component: not empty, not
/// `.` or `..`, and with no separator or NUL. Shard ids and collection
/// names become directory names under the data directory.
pub(super) fn check_path_component(what: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value == "." || value == ".." {
        return Err(format!(
            "{what} {value:?} cannot name a directory: it is empty, \".\" or \"..\""
        ));
    }
    if let Some(bad) = value.chars().find(|c| matches!(c, '/' | '\\' | '\0')) {
        return Err(format!(
            "{what} {value:?} contains {bad:?}; it names a directory and must be one path \
             component"
        ));
    }
    Ok(())
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}
